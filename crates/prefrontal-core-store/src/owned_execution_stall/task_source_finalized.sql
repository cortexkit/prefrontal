-- The same row as task_source.sql for a finalized task, which its partial
-- covering index leaves out. A finalized task is terminal, so this is read only
-- when a stall's task has just finished, and the wide record read is rare.
SELECT o.agent_id,
  MAX(COALESCE(t.first_started_at,t.time_created),
    COALESCE((SELECT MAX(p.resumed_at) FROM manager_task_pause p
      WHERE p.background_task_id=t.background_task_id), 0)),
  1,
  t.session_id,
  (SELECT x.work_item_id FROM work_item_executions x
    WHERE x.background_task_id=t.background_task_id ORDER BY x.created_at DESC LIMIT 1)
FROM manager_task t
LEFT JOIN work_owner o ON o.kind='task' AND o.id=t.background_task_id
WHERE t.background_task_id=?1 AND t.finalized_at IS NOT NULL
