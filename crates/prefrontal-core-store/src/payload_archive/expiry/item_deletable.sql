-- Whether nothing can still need the brief of item ?1. It goes with the texts of
-- its tasks. An item without a deleted task goes when it closed at or before ?2.
-- ?3 keeps an item that was written a moment ago. The page that finds the items
-- leaves out those whose description isn't a worker's brief.
SELECT 1 FROM work_items w
LEFT JOIN campaign c ON c.campaign_id=w.campaign_id
WHERE w.id=?1 AND w.description IS NOT NULL
  AND w.status IN ('done','cancelled') AND w.updated_at<=?3
  -- A cancelled slice of a running campaign can be started again.
  AND (c.phase IS NULL OR c.phase IN ('done','failed','superseded'))
  AND NOT EXISTS(SELECT 1 FROM work_settlement_saga s INDEXED BY work_settlement_saga_settling_idx
    CROSS JOIN json_each(s.affected_items_json) a
    WHERE s.outcome='settling' AND a.value=w.id)
  -- Each task keeps its texts for its own reasons, and the brief with them.
  AND NOT EXISTS(SELECT 1 FROM work_item_executions x
    CROSS JOIN manager_task t ON t.background_task_id=x.background_task_id
    WHERE x.work_item_id=w.id
      AND (t.substrate_run_json IS NOT NULL OR t.substrate_run_archive_sha256 IS NOT NULL
        OR t.routing_json IS NOT NULL OR t.routing_archive_sha256 IS NOT NULL
        OR t.initial_prompt_json IS NOT NULL OR t.initial_prompt_archive_sha256 IS NOT NULL
        OR t.prompt IS NOT NULL))
  AND (EXISTS(SELECT 1 FROM work_item_executions x
      CROSS JOIN manager_task t ON t.background_task_id=x.background_task_id
      WHERE x.work_item_id=w.id
        AND (t.prompt_deleted_at IS NOT NULL OR t.initial_prompt_deleted_at IS NOT NULL))
    -- Without a task, only launch settings or a slice show that the item was
    -- written for a worker. Somebody's own plan has neither.
    OR (COALESCE(w.completed_at,w.updated_at)<=?2
      AND (w.run_defaults_json IS NOT NULL OR w.campaign_id IS NOT NULL
        OR EXISTS(SELECT 1 FROM work_item_executions x WHERE x.work_item_id=w.id))))
