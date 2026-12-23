  -- Starting from an owner's index would revisit every task they ever launched.
  SELECT owner.agent_id, x.rowid AS key, wi.id, wi.updated_at AS at, wi.type,
    wi.campaign_id, wi.status AS item_status,
    t.background_task_id AS execution_id,
    COALESCE(t.completed_at,t.time_updated) AS terminal_at,
    MAX(COALESCE(t.completed_at,t.time_updated),COALESCE((
      SELECT MAX(r.snapshotted_at) FROM manager_task_result r{result_index}
      WHERE r.background_task_id=t.background_task_id
        AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)
    ),-1)) AS review_at,
    CASE WHEN json_valid(t.progress_json)
      THEN json_type(t.progress_json,'$.follow_up_failure.reason')='text' ELSE 0 END AS follow_up_failed,
    ({needs_selection}) AS needs_selection
  FROM work_item_executions x INDEXED BY work_waiting_execution_idx
  {early_owner_join}
  CROSS JOIN manager_task t{task_index} ON t.background_task_id=x.background_task_id
  {late_owner_join}
  JOIN work_items wi ON wi.id=x.work_item_id
  WHERE x.terminal_state IS NULL AND x.adoption_state IS NULL
    AND wi.status NOT IN ('done','cancelled')
    AND t.finalized_at IS NULL
    AND COALESCE(t.task_state,t.status_snapshot) IN ('completed','error','cancelled','interrupt')
    AND NOT EXISTS (
      SELECT 1 FROM effect_intent prompt INDEXED BY effect_intent_target_type_status_idx
      WHERE prompt.target_session=t.session_id AND prompt.task_id=t.background_task_id
        AND prompt.effect_type='prompt_session'
        AND prompt.created_at>MAX(COALESCE(t.completed_at,t.time_updated),COALESCE((
          SELECT MAX(r.snapshotted_at) FROM manager_task_result r{result_index}
          WHERE r.background_task_id=t.background_task_id
            AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)
        ),-1))
    )
