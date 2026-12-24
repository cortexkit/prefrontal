-- Closed items with a brief that closed after the key (?1, ?2) or together with it.
-- `decided` is 1 when a task of the item had its texts deleted: the brief then
-- goes too, however recently the item closed. Otherwise the folder's settings
-- decide. A campaign's slice has no folder of its own, only its campaign's.
SELECT COALESCE(w.completed_at,w.updated_at),w.id,
  EXISTS(SELECT 1 FROM work_item_executions x
    CROSS JOIN manager_task t ON t.background_task_id=x.background_task_id
    WHERE x.work_item_id=w.id
      AND (t.prompt_deleted_at IS NOT NULL OR t.initial_prompt_deleted_at IS NOT NULL)) AS decided,
  COALESCE(CASE WHEN json_valid(w.run_defaults_json) AND json_type(w.run_defaults_json,'$.root')='text'
      THEN json_extract(w.run_defaults_json,'$.root') END,
    w.origin_directory,
    (SELECT COALESCE(c.caller_origin_dir,c.caller_directory) FROM consult c WHERE c.consult_id=w.campaign_id),
    '') AS root
FROM work_items w INDEXED BY work_items_brief_expiry_idx
WHERE w.status IN ('done','cancelled') AND w.description IS NOT NULL AND w.type<>'epic'
  AND (w.campaign_id IS NULL OR (w.campaign_role GLOB 's[0-9]*' AND w.campaign_role NOT GLOB '*v'))
  -- SQLite seeks to an expression only by a plain comparison, not by the pair.
  AND COALESCE(w.completed_at,w.updated_at)>=?1
  AND (COALESCE(w.completed_at,w.updated_at),w.id)>(?1,?2)
ORDER BY COALESCE(w.completed_at,w.updated_at),w.id LIMIT +?3
