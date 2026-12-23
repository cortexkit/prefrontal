WITH owners(agent_id) AS (SELECT value FROM json_each(?1) WHERE ?7 IS NOT NULL),
item_ids AS (
  SELECT x.work_item_id AS id,o.agent_id FROM manager_task_pause p INDEXED BY manager_task_pause_active_idx
  CROSS JOIN work_item_executions x ON x.background_task_id=p.background_task_id
  CROSS JOIN work_owner o ON o.kind='item' AND o.id=x.work_item_id
  WHERE p.resumed_at IS NULL AND EXISTS (SELECT 1 FROM manager_task t
     WHERE t.background_task_id=p.background_task_id AND t.finalized_at IS NULL) AND o.agent_id IN (SELECT agent_id FROM owners)
    AND x.id=(SELECT nx.id FROM work_item_executions nx WHERE nx.work_item_id=x.work_item_id
      ORDER BY nx.created_at DESC,nx.id DESC LIMIT 1)
), task_ids AS (
  SELECT p.background_task_id,o.agent_id FROM manager_task_pause p INDEXED BY manager_task_pause_active_idx
  CROSS JOIN work_owner o ON o.kind='task' AND o.id=p.background_task_id
  WHERE p.resumed_at IS NULL AND EXISTS (SELECT 1 FROM manager_task t
     WHERE t.background_task_id=p.background_task_id AND t.finalized_at IS NULL) AND o.agent_id IN (SELECT agent_id FROM owners)
), consult_ids AS (
  SELECT p.consult_id,o.agent_id FROM consult_pause p INDEXED BY consult_pause_open
  CROSS JOIN work_owner o ON o.kind='consult' AND o.id=p.consult_id
  WHERE p.resumed_at IS NULL AND o.agent_id IN (SELECT agent_id FROM owners)
),
sidekick_ids(request_id,agent_id) AS (SELECT NULL,NULL WHERE 0),
v2_ids(id,agent_id) AS (SELECT NULL,NULL WHERE 0)
