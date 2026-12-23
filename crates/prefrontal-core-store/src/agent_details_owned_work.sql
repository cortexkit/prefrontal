, work AS (
  SELECT 'mason' AS kind, wi.id, wi.title,
    CASE WHEN p.paused_at IS NOT NULL THEN 'paused'
      WHEN wi.status IN ('done','cancelled','settled') THEN wi.status
      ELSE COALESCE(t.task_state,wi.status) END AS status, t.model_json,
    t.started_at AS started_at_ms, COALESCE(t.completed_at,wi.completed_at) AS ended_at_ms,
    e.work_quality AS score, t.background_task_id AS task_id, NULL AS broca_session,
    wi.created_at AS sort_at, wi.title AS given_title, wi.description AS prompt,
    'work_item' AS source, o.agent_id, p.paused_at, p.reason AS paused_reason
  FROM item_ids o CROSS JOIN work_items wi ON wi.id=o.id
  LEFT JOIN work_item_executions x ON x.id=(SELECT nx.id FROM work_item_executions nx
    WHERE nx.work_item_id=wi.id ORDER BY nx.created_at DESC,nx.id DESC LIMIT 1)
  LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
  LEFT JOIN manager_task_pause p ON p.background_task_id=t.background_task_id AND p.resumed_at IS NULL AND t.finalized_at IS NULL
  LEFT JOIN manager_task_evaluation e ON e.background_task_id=t.background_task_id
  WHERE wi.type IN ('task','decision')
    AND (?6 IS NULL OR 'mason' IN (SELECT value FROM json_each(?6)))
    AND (x.id IS NOT NULL OR (wi.campaign_id IS NOT NULL AND wi.campaign_role GLOB 's[0-9]*'))
  UNION ALL
  SELECT 'sidekick',t.background_task_id,COALESCE(t.description,t.background_task_id),
    CASE WHEN p.paused_at IS NOT NULL THEN 'paused' ELSE COALESCE(t.task_state,t.status_snapshot) END,t.model_json,t.started_at,t.completed_at,
    e.work_quality,t.background_task_id,NULL,t.time_created,t.description,t.prompt,'task',o.agent_id,p.paused_at,p.reason
  FROM task_ids o CROSS JOIN manager_task t USING(background_task_id)
    LEFT JOIN manager_task_evaluation e USING(background_task_id)
    LEFT JOIN manager_task_pause p ON p.background_task_id=t.background_task_id AND p.resumed_at IS NULL AND t.finalized_at IS NULL
  WHERE (?6 IS NULL OR 'sidekick' IN (SELECT value FROM json_each(?6)))
    AND NOT EXISTS(SELECT 1 FROM work_item_executions x WHERE x.background_task_id=t.background_task_id)
  UNION ALL
  SELECT 'sidekick',s.request_id,s.title,CASE w.state WHEN 'open' THEN 'running' WHEN 'done' THEN 'answered' WHEN 'session_ended' THEN 'lost' ELSE COALESCE(w.state,s.status) END,s.model_json,s.started_at_ms,
    COALESCE(w.ended_at_ms,s.ended_at_ms),NULL,NULL,
    s.session_id,s.started_at_ms,s.caller_title,s.request,
    CASE WHEN s.request IS NULL THEN 'sidekick_legacy' ELSE 'sidekick' END, o.agent_id,NULL,NULL
  FROM sidekick_ids o CROSS JOIN agent_sidekick_work s USING(request_id) LEFT JOIN awaited_work w ON w.module_id='prefrontal' AND w.work_key=s.request_id WHERE 1
    AND (?6 IS NULL OR 'sidekick' IN (SELECT value FROM json_each(?6)))
  UNION ALL
  SELECT CASE c.consult_kind WHEN 'spec' THEN 'spec_campaign' ELSE 'consult' END,
    c.consult_id,COALESCE(json_extract(c.prompt_json,'$.prompt'),c.consult_id),
    -- A V1 spec that nothing can move without its owner reads awaiting_owner,
    -- not its engine phase: a dispatch whose minted graph has no open leaf and
    -- at least one cancelled leaf (only the owner can re-arm a stopped slice),
    -- or a review whose campaign is parked
    -- with holding_reason='escalation_parked'. An all-done graph closes on its own.
    CASE WHEN cp.paused_at IS NOT NULL THEN 'paused'
      WHEN c.consult_kind='spec' AND c.phase='dispatch' AND EXISTS (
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
    c.created_at,NULL,json_extract(c.prompt_json,'$.prompt'),c.consult_kind, o.agent_id,cp.paused_at,cp.reason
  FROM consult_ids o CROSS JOIN consult c USING(consult_id)
  LEFT JOIN consult_pause cp ON cp.consult_id=c.consult_id AND cp.resumed_at IS NULL
  WHERE c.parent_consult_id IS NULL
    AND (?6 IS NULL OR (CASE c.consult_kind WHEN 'spec' THEN 'spec_campaign' ELSE 'consult' END)
      IN (SELECT value FROM json_each(?6)))
)
