SELECT bg_task_id AS task_id,created_at,rowid AS candidate_rowid,0 AS superseded_link,
  state AS dispatch_state,1 AS live_link
FROM work_dispatch_intent WHERE item_id=?1 AND superseded_at IS NULL
UNION ALL
SELECT e.background_task_id,e.created_at,e.rowid,
  EXISTS(SELECT 1 FROM work_dispatch_intent d
    WHERE d.item_id=?1 AND d.bg_task_id=e.background_task_id),
  NULL,e.terminal_state IS NULL
FROM work_item_executions e WHERE e.work_item_id=?1 AND e.adoption_state IS NULL
  AND NOT EXISTS(SELECT 1 FROM work_dispatch_intent d
    WHERE d.item_id=?1 AND d.bg_task_id=e.background_task_id AND d.superseded_at IS NULL)
  AND (NOT EXISTS(SELECT 1 FROM work_dispatch_intent d
    WHERE d.item_id=?1 AND d.bg_task_id=e.background_task_id)
    OR (e.terminal_state IS NULL AND EXISTS(
      SELECT 1 FROM work_items wi JOIN manager_task t ON t.background_task_id=e.background_task_id
      WHERE wi.id=e.work_item_id
        AND COALESCE(t.started_at,e.created_at)>=COALESCE(wi.rearm_at,0))))
