SELECT x.work_item_id,x.background_task_id,
  COALESCE(t.task_state,t.status_snapshot),t.finalized_at,
  COALESCE(t.completed_at,t.time_updated) AS terminal_at,t.worktree_json,
  EXISTS(SELECT 1 FROM manager_task_result r
    WHERE r.background_task_id=t.background_task_id
      AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)) AS has_result,
  {details} ({needs_selection}) AS needs_selection,t.parent_session_id
FROM work_item_executions x INDEXED BY work_item_executions_reviewable_idx
  JOIN manager_task t ON t.background_task_id=x.background_task_id
  JOIN work_items wi ON wi.id=x.work_item_id
WHERE {unsettled_predicate}
