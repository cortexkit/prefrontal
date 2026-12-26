SELECT p.background_task_id, p.paused_at, p.reason, p.last_reminded_at,
  COALESCE((SELECT w.title FROM work_item_executions x JOIN work_items w ON w.id=x.work_item_id
    WHERE x.background_task_id=t.background_task_id ORDER BY x.created_at DESC LIMIT 1),
    t.description, t.background_task_id),
  COALESCE(p.reminder_since,p.paused_at), COALESCE(p.operator_paused,0)
FROM manager_task_pause p INDEXED BY manager_task_pause_reminder_due
CROSS JOIN manager_task t ON t.background_task_id=p.background_task_id
WHERE p.resumed_at IS NULL
  AND COALESCE(p.last_reminded_at + 14400000, COALESCE(p.reminder_since,p.paused_at) + 7200000) <= ?1
  AND (COALESCE(p.operator_paused,0)=0 OR p.last_reminded_at IS NULL)
  AND (?2 IS NULL OR p.background_task_id=?2)
  AND t.finalized_at IS NULL AND t.recovery_state IS NOT 'terminal'
  AND COALESCE(t.task_state,t.status_snapshot) NOT IN ('completed','error','cancelled','timeout','interrupt')
  AND NOT EXISTS(SELECT 1 FROM work_item_executions x
    WHERE x.background_task_id=t.background_task_id AND x.terminal_state IS NOT NULL)
