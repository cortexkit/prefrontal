-- Ended spec campaigns whose work graph may still need repair. Every start waits for
-- this, and ended campaigns are kept, so it selects only those with an open epic or
-- slice, a dispatch left unsettled on a cancelled item, or an attempt of the epic
-- itself that never finished. A closed epic alone proves nothing, because a slice can
-- be re-armed under it.
SELECT DISTINCT epic.campaign_id
FROM work_items epic
JOIN work_graph_mint mint
  ON mint.epic_id=epic.id AND mint.campaign_id=epic.campaign_id
JOIN consult c ON c.consult_id=epic.campaign_id
WHERE epic.type='epic'
  AND substr(epic.id,1,6)='wi:ct_'
  AND c.consult_kind='spec'
  AND c.phase IN ('done','failed','superseded')
  AND (epic.status<>'done'
    OR EXISTS (
      SELECT 1 FROM work_items leaf
      WHERE leaf.campaign_id=epic.campaign_id AND leaf.parent_id=epic.id
        AND leaf.status NOT IN ('done','cancelled'))
    OR epic.campaign_id IN (
      SELECT intent.campaign_id FROM work_dispatch_intent intent
      CROSS JOIN work_items leaf ON leaf.id=intent.item_id
      WHERE intent.state IN ('pending','launched') AND leaf.status='cancelled')
    OR EXISTS (
      SELECT 1 FROM (
        SELECT background_task_id AS id FROM work_item_executions WHERE work_item_id=epic.id
        UNION ALL
        SELECT bg_task_id FROM work_dispatch_intent WHERE item_id=epic.id) attempt
      CROSS JOIN manager_task task ON task.background_task_id=attempt.id
      WHERE task.finalized_at IS NULL))
ORDER BY epic.campaign_id
