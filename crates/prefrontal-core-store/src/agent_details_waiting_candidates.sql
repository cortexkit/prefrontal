, owners(agent_id) AS (SELECT value FROM json_each(?1) WHERE ?7 IS NOT NULL),
item_ids AS (
  SELECT x.work_item_id AS id,o.agent_id FROM routing_launch_waits t
  CROSS JOIN work_item_executions x INDEXED BY work_item_executions_background_task_id_idx USING(background_task_id)
  CROSS JOIN work_owner o ON o.kind='item' AND o.id=x.work_item_id
  WHERE o.agent_id IN (SELECT agent_id FROM owners)
    AND x.id=(SELECT nx.id FROM work_item_executions nx WHERE nx.work_item_id=x.work_item_id
      ORDER BY nx.created_at DESC,nx.id DESC LIMIT 1)
), task_ids AS (
  SELECT t.background_task_id,o.agent_id FROM routing_launch_waits t
  CROSS JOIN work_owner o ON o.kind='task' AND o.id=t.background_task_id
  WHERE o.agent_id IN (SELECT agent_id FROM owners)
), consult_ids(consult_id,agent_id) AS (SELECT NULL,NULL WHERE 0),
sidekick_ids(request_id,agent_id) AS (SELECT NULL,NULL WHERE 0)
