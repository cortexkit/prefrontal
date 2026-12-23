  t.session_id,t.completed_at,wi.created_at,t.terminal_reason,
  (SELECT newest.result_text FROM manager_task_result newest
    WHERE newest.background_task_id=t.background_task_id
      AND newest.snapshotted_at>=COALESCE(t.started_at,t.time_created)
    ORDER BY newest.declaration_ordinal DESC LIMIT 1) AS latest_result_text,
  (SELECT COUNT(*) FROM manager_task_result declarations
    WHERE declarations.background_task_id=t.background_task_id) AS declaration_count,
  (SELECT intent.ordinal FROM work_dispatch_intent intent
    WHERE intent.item_id=x.work_item_id AND intent.bg_task_id=x.background_task_id
      AND intent.superseded_at IS NULL
    ORDER BY intent.created_at DESC LIMIT 1) AS settlement_generation,
  CASE WHEN json_valid(t.progress_json)
    THEN json_extract(t.progress_json,'$.follow_up_failure.reason') END,
