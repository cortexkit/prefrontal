WITH owners(agent_id) AS (SELECT value FROM json_each(?1)),
-- These partial covering indexes contain only live candidates. Ownership is a
-- primary-key lookup after state filtering, never a walk through agent history.
live_tasks AS (
  SELECT t.background_task_id,t.task_state,t.status_snapshot FROM manager_task t INDEXED BY ownership_live_tasks
  WHERE COALESCE(t.task_state,t.status_snapshot) NOT IN ('completed','error','cancelled','interrupt')
    AND (?7 IS NOT 'running' OR t.task_state IN ('starting','running','completing') OR (t.task_state IS NULL AND t.status_snapshot='running'))
), item_ids AS (
  SELECT x.work_item_id AS id,o.agent_id FROM live_tasks t CROSS JOIN work_item_executions x USING(background_task_id)
    CROSS JOIN work_owner o ON o.kind='item' AND o.id=x.work_item_id
  WHERE ?7='running' AND o.agent_id IN (SELECT agent_id FROM owners)
    AND x.id=(SELECT nx.id FROM work_item_executions nx WHERE nx.work_item_id=x.work_item_id ORDER BY nx.created_at DESC,nx.id DESC LIMIT 1)
  UNION ALL
  SELECT wi.id,o.agent_id FROM work_items wi INDEXED BY ownership_live_items CROSS JOIN work_owner o ON o.kind='item' AND o.id=wi.id
  WHERE ?7='active' AND wi.status NOT IN ('done','cancelled','settled') AND o.agent_id IN (SELECT agent_id FROM owners)
), task_ids AS (
  SELECT t.background_task_id,o.agent_id FROM live_tasks t CROSS JOIN work_owner o ON o.kind='task' AND o.id=t.background_task_id
  WHERE o.agent_id IN (SELECT agent_id FROM owners)
), consult_ids AS (
  SELECT c.consult_id,o.agent_id FROM consult c INDEXED BY ownership_live_consults CROSS JOIN work_owner o ON o.kind='consult' AND o.id=c.consult_id
  WHERE c.phase NOT IN ('done','failed','superseded') AND o.agent_id IN (SELECT agent_id FROM owners)
    AND (?7 IS NOT 'running' OR c.phase NOT IN ('approval','clarify','mint_pending'))
), sidekick_ids AS (
  SELECT s.request_id,s.agent_id FROM agent_sidekick_work s INDEXED BY ownership_live_sidekicks
  WHERE s.status NOT IN ('answered','failed','lost','cancelled','timed_out') AND s.agent_id IN (SELECT agent_id FROM owners)
    AND (?7 IS NOT 'running' OR s.status='running')
  UNION
   -- SQLite 3.54.1 otherwise seeks the module in the full history index.
   SELECT w.work_key,s.agent_id FROM awaited_work w INDEXED BY awaited_work_module_open
     CROSS JOIN agent_sidekick_work s ON s.request_id=w.work_key
   WHERE w.module_id='prefrontal' AND w.state='open' AND s.agent_id IN (SELECT agent_id FROM owners)
)
