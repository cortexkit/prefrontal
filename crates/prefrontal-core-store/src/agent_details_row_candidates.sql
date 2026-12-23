-- Resolve IDs before hydrating the shared work projection; no history scan
-- or latest-attempt restriction applies to the requested execution ID.
WITH item_ids AS (
  -- Adopted links are retained for review, but do not own the execution.
  SELECT o.id,o.agent_id FROM work_owner o WHERE o.kind='item' AND o.id=COALESCE(
    (SELECT x.work_item_id FROM work_item_executions x
       WHERE x.background_task_id=?1 AND x.adoption_state IS NULL), ?1)
  UNION ALL
  -- Work without an owner still resolves by id so the app can open a link
  -- to it; the reply omits ownerAgentId instead of refusing the row.
  SELECT wi.id,NULL FROM work_items wi WHERE wi.id=COALESCE(
    (SELECT x.work_item_id FROM work_item_executions x
       WHERE x.background_task_id=?1 AND x.adoption_state IS NULL), ?1)
    AND NOT EXISTS(SELECT 1 FROM work_owner o WHERE o.kind='item' AND o.id=wi.id)
), task_ids AS (
  SELECT o.id AS background_task_id,o.agent_id FROM work_owner o WHERE o.kind='task' AND o.id=?1
  UNION ALL
  SELECT t.background_task_id,NULL FROM manager_task t WHERE t.background_task_id=?1
    AND NOT EXISTS(SELECT 1 FROM work_owner o WHERE o.kind='task' AND o.id=t.background_task_id)
), consult_ids AS (
  SELECT o.id AS consult_id,o.agent_id FROM work_owner o WHERE o.kind='consult' AND o.id=?1
  UNION ALL
  SELECT c.consult_id,NULL FROM consult c WHERE c.consult_id=?1
    AND NOT EXISTS(SELECT 1 FROM work_owner o WHERE o.kind='consult' AND o.id=c.consult_id)
), sidekick_ids AS (
  -- A module's request has no agent; it resolves with a NULL owner.
  SELECT s.request_id,s.agent_id FROM agent_sidekick_work s WHERE s.request_id=?1
)
