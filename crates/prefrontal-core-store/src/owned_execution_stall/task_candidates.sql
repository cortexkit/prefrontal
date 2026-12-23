SELECT background_task_id FROM manager_task INDEXED BY ownership_live_tasks
WHERE COALESCE(task_state,status_snapshot) NOT IN ('completed','error','cancelled','interrupt')
  AND task_state IN ('pending','starting','running','completing','detached_pending','detached_running')
UNION
SELECT background_task_id FROM manager_task INDEXED BY ownership_live_tasks
WHERE COALESCE(task_state,status_snapshot) NOT IN ('completed','error','cancelled','interrupt')
  AND task_state IS NULL AND status_snapshot IN ('pending','running')
UNION
SELECT execution_id FROM owned_execution_stall WHERE kind='task'
