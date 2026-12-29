WITH routing_launch_waits AS MATERIALIZED (
  SELECT t.background_task_id, json_extract(t.progress_json,'$.masonAccountLaunchWait.wait.reason') AS reason
  FROM manager_task t INDEXED BY manager_task_queued_launch_idx
  WHERE t.task_state='pending' AND t.started_at IS NULL AND t.session_id IS NULL
    AND t.finalized_at IS NULL AND t.recovery_state!='terminal'
    AND CASE WHEN json_valid(t.progress_json) THEN
      json_type(t.progress_json,'$.masonAccountLaunchWait.wait.reason')='text' END
    AND NOT EXISTS (SELECT 1 FROM manager_task_pause p INDEXED BY manager_task_pause_active_idx
      WHERE p.background_task_id=t.background_task_id AND p.resumed_at IS NULL)
)
