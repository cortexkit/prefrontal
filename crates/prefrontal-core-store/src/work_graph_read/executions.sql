SELECT x.id, x.work_item_id, x.background_task_id, x.created_at, x.terminal_state,
  x.terminalized_at, t.task_state, t.first_started_at, t.completed_at, t.model_json,
  -- A detached worker is stopped until its owner resumes it, without a pause row.
  COALESCE(p.paused_at, CASE WHEN t.task_state IN ('detached_running','detached_pending')
      AND t.finalized_at IS NULL AND x.terminal_state IS NULL
    THEN COALESCE(CASE WHEN json_valid(t.progress_json)
      THEN json_extract(t.progress_json,'$.hostCrashHold.at') END, t.time_updated) END),
  p.reason,
  CASE WHEN t.task_state IN ('error','interrupt') THEN t.terminal_reason END,
  CASE WHEN t.task_state IN ('error','interrupt') THEN t.last_error END,
  CASE WHEN t.task_state IN ('error','interrupt') AND json_valid(t.progress_json)
    THEN json_object('providerPolicyRefusal', t.progress_json -> '$.providerPolicyRefusal',
                     'runnerCauses', t.progress_json -> '$.runnerCauses') END
FROM work_items w JOIN work_item_executions x ON x.work_item_id=w.id
LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
LEFT JOIN manager_task_pause p ON p.background_task_id=t.background_task_id AND p.resumed_at IS NULL AND t.finalized_at IS NULL
WHERE w.campaign_id=?1 AND w.type IN ('task','decision');
