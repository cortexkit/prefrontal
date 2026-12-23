-- Resolve retained caller links for a whole page before hydrating any parents.
-- CROSS JOIN keeps the small requested page outside indexed ledger lookups;
-- otherwise SQLite may scan entire task or work-item tables for each level.
WITH requested AS MATERIALIZED (
  SELECT CAST(key AS INTEGER) AS ordinal,
    json_extract(value,'$.source') AS source, json_extract(value,'$.id') AS id
  FROM json_each(?2)
), callers AS (
  SELECT r.ordinal,c.caller_session AS session FROM requested r
    CROSS JOIN consult c ON c.consult_id=r.id WHERE r.source IN ('verdict','campaign','spec')
  UNION
  SELECT r.ordinal,t.parent_session_id FROM requested r CROSS JOIN manager_task t
    ON t.background_task_id=r.id WHERE r.source='task'
  UNION
  SELECT r.ordinal,w.created_by FROM requested r CROSS JOIN work_items w ON w.id=r.id
    WHERE r.source='work_item' AND w.campaign_id IS NULL
      AND NOT EXISTS (SELECT 1 FROM work_items p WHERE p.id=w.parent_id AND p.campaign_id IS NOT NULL)
  UNION
   SELECT r.ordinal,t.session_id FROM requested r CROSS JOIN awaited_work w
     ON w.module_id='prefrontal' AND w.work_key=r.id AND w.owner_kind='worker'
     JOIN manager_task t ON t.background_task_id=w.owner_id
     WHERE r.source IN ('sidekick','sidekick_legacy')
  UNION
  SELECT r.ordinal,l.session_id FROM requested r CROSS JOIN worker_tool_call l
    ON l.request_id=r.id WHERE r.source IN ('sidekick','sidekick_legacy')
), caller_tasks AS (
  SELECT c.ordinal,t.background_task_id AS id FROM callers c CROSS JOIN manager_task t ON t.session_id=c.session
  UNION
  SELECT c.ordinal,s.task_id FROM callers c CROSS JOIN session_scope s ON s.bound_session=c.session
    WHERE s.task_id IS NOT NULL
), links AS (
  SELECT r.ordinal,'consult' AS kind,c.consult_id AS id FROM requested r CROSS JOIN work_items w ON w.id=r.id
    LEFT JOIN work_items p ON p.id=w.parent_id
    CROSS JOIN consult c ON c.consult_id=COALESCE(w.campaign_id,p.campaign_id) AND c.consult_kind='spec'
    WHERE r.source='work_item'
  UNION
  SELECT c.ordinal,'item',x.work_item_id FROM caller_tasks c CROSS JOIN work_item_executions x
    ON x.background_task_id=c.id
), item_ids AS (
  SELECT DISTINCT o.id,o.agent_id FROM links l CROSS JOIN work_owner o ON o.kind='item' AND o.id=l.id
    WHERE l.kind='item' AND o.agent_id=json_extract(?1,'$[0]')
), consult_ids AS (
  SELECT DISTINCT o.id AS consult_id,o.agent_id FROM links l CROSS JOIN work_owner o ON o.kind='consult' AND o.id=l.id
    WHERE l.kind='consult' AND o.agent_id=json_extract(?1,'$[0]')
), task_ids AS (SELECT NULL AS background_task_id,NULL AS agent_id WHERE 0),
sidekick_ids AS (SELECT NULL AS request_id,NULL AS agent_id WHERE 0)
