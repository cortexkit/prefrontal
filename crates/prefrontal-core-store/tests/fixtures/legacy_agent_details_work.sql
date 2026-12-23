-- Frozen pre-ownership query: an independent oracle for cutover parity tests.
WITH RECURSIVE owners(agent_id) AS (
  SELECT value FROM json_each(?1)
), owner_sessions(agent_id,session) AS (
  SELECT o.agent_id,json_extract(a.residence_address_json,'$.session') FROM owners o JOIN agent a USING(agent_id)
  UNION SELECT o.agent_id,json_extract(a.residence_address_json,'$.lineage') FROM owners o JOIN agent a USING(agent_id)
  UNION SELECT o.agent_id,s.bound_session FROM owners o JOIN session_scope s USING(agent_id)
  UNION SELECT s.agent_id,t.session_id FROM manager_task t JOIN owner_sessions s ON t.parent_session_id=s.session
), owned_task_ids(agent_id,background_task_id) AS (
  SELECT s.agent_id,t.background_task_id FROM owner_sessions s CROSS JOIN manager_task t ON t.parent_session_id=s.session
  UNION
  SELECT o.agent_id,w.task_id FROM owners o JOIN session_scope h USING(agent_id)
    JOIN session_scope w ON w.parent_ref=h.scope_ref WHERE w.task_id IS NOT NULL
), owned_tasks AS (
  SELECT ids.agent_id,t.* FROM owned_task_ids ids CROSS JOIN manager_task t USING(background_task_id)
), owned_work_items(agent_id,id) AS (
  SELECT ids.agent_id,x.work_item_id FROM owned_task_ids ids CROSS JOIN work_item_executions x USING(background_task_id)
  UNION SELECT s.agent_id,work_items.id FROM owner_sessions s CROSS JOIN work_items ON work_items.created_by=s.session
  UNION SELECT s.agent_id,work_items.id FROM owner_sessions s CROSS JOIN consult c ON c.caller_session=s.session
    CROSS JOIN work_items ON work_items.campaign_id=c.consult_id
), work AS (
  SELECT 'mason' AS kind, wi.id, wi.title,
    CASE WHEN wi.status IN ('done','cancelled','settled') THEN wi.status
      ELSE COALESCE(t.task_state,wi.status) END AS status, t.model_json,
    t.started_at AS started_at_ms, COALESCE(t.completed_at,wi.completed_at) AS ended_at_ms,
    e.work_quality AS score, t.background_task_id AS task_id, NULL AS broca_session,
    wi.created_at AS sort_at, wi.title AS given_title, wi.description AS prompt,
    'work_item' AS source, ow.agent_id
  FROM owned_work_items ow CROSS JOIN work_items wi ON wi.id=ow.id
  LEFT JOIN work_item_executions x ON x.id=(SELECT nx.id FROM work_item_executions nx
    WHERE nx.work_item_id=wi.id ORDER BY nx.created_at DESC,nx.id DESC LIMIT 1)
  LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
  LEFT JOIN manager_task_evaluation e ON e.background_task_id=t.background_task_id
  WHERE wi.type IN ('task','decision')
    AND (?6 IS NULL OR 'mason' IN (SELECT value FROM json_each(?6)))
    AND (x.id IS NOT NULL OR (wi.campaign_id IS NOT NULL AND wi.campaign_role GLOB 's[0-9]*'))
    AND (t.background_task_id IN (SELECT background_task_id FROM owned_tasks WHERE agent_id=ow.agent_id)
      OR (t.background_task_id IS NULL AND wi.created_by IN (SELECT session FROM owner_sessions WHERE agent_id=ow.agent_id))
      OR wi.campaign_id IN (SELECT consult_id FROM consult WHERE caller_session IN (SELECT session FROM owner_sessions WHERE agent_id=ow.agent_id)))
  UNION ALL
  SELECT 'sidekick',t.background_task_id,COALESCE(t.description,t.background_task_id),
    COALESCE(t.task_state,t.status_snapshot),t.model_json,t.started_at,t.completed_at,
    e.work_quality,t.background_task_id,NULL,t.time_created,t.description,t.prompt,'task',t.agent_id
  FROM owned_tasks t LEFT JOIN manager_task_evaluation e USING(background_task_id)
  WHERE (?6 IS NULL OR 'sidekick' IN (SELECT value FROM json_each(?6)))
    AND NOT EXISTS(SELECT 1 FROM work_item_executions x WHERE x.background_task_id=t.background_task_id)
  UNION ALL
  SELECT 'sidekick',s.request_id,s.title,COALESCE(d.state,s.status),s.model_json,s.started_at_ms,
    COALESCE(d.finished_at_ms,s.ended_at_ms),NULL,NULL,
    s.session_id,s.started_at_ms,s.caller_title,s.request,
    CASE WHEN s.request IS NULL THEN 'sidekick_legacy' ELSE 'sidekick' END, o.agent_id
  FROM owners o JOIN agent_sidekick_work s USING(agent_id) LEFT JOIN sidekick_detached_request d USING(request_id) WHERE 1
    AND (?6 IS NULL OR 'sidekick' IN (SELECT value FROM json_each(?6)))
  UNION ALL
  SELECT CASE c.consult_kind WHEN 'spec' THEN 'spec_campaign' ELSE 'consult' END,
    c.consult_id,COALESCE(json_extract(c.prompt_json,'$.prompt'),c.consult_id),
    CASE WHEN c.consult_kind='spec' AND c.phase='dispatch' AND EXISTS (
        SELECT 1 FROM campaign p
        JOIN work_graph_mint m ON m.campaign_id=p.campaign_id AND m.revision=p.spec_rounds_used
        JOIN work_items epic ON epic.id=m.epic_id
        WHERE p.campaign_id=c.consult_id AND epic.status NOT IN ('done','cancelled')
          AND EXISTS (SELECT 1 FROM work_items wi WHERE wi.campaign_id=c.consult_id
            AND wi.parent_id=m.epic_id AND wi.status='cancelled')
          AND NOT EXISTS (SELECT 1 FROM work_items wi WHERE wi.campaign_id=c.consult_id
            AND wi.parent_id=m.epic_id AND wi.status NOT IN ('done','cancelled')))
      THEN 'awaiting_owner'
      WHEN c.consult_kind='spec' AND c.phase IN ('fanout','merge') AND EXISTS (
        SELECT 1 FROM campaign p WHERE p.campaign_id=c.consult_id AND p.holding_reason='escalation_parked')
      THEN 'awaiting_owner'
      ELSE c.phase END,
    NULL,c.created_at,CASE WHEN c.phase IN ('done','failed','superseded') THEN c.updated_at END,
    NULL,NULL,
    (SELECT a.session_id FROM llm_attempt a
      WHERE a.consult_id=c.consult_id ORDER BY a.created_at DESC,a.attempt_id DESC LIMIT 1),
    c.created_at,NULL,json_extract(c.prompt_json,'$.prompt'),c.consult_kind, o.agent_id
  FROM owners o JOIN consult c ON c.caller_session IN (SELECT session FROM owner_sessions WHERE agent_id=o.agent_id)
  WHERE c.parent_consult_id IS NULL
    AND (?6 IS NULL OR (CASE c.consult_kind WHEN 'spec' THEN 'spec_campaign' ELSE 'consult' END)
      IN (SELECT value FROM json_each(?6)))
)
