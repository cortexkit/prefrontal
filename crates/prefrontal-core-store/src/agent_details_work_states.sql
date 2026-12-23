-- Counts need states, not prompts, evaluations or the latest provider session.
, work(kind,status,task_id,source,agent_id) AS (
  SELECT 'mason',CASE WHEN wi.status IN ('done','cancelled','settled') THEN wi.status ELSE COALESCE(t.task_state,wi.status) END,
    t.background_task_id,'work_item',o.agent_id FROM item_ids o CROSS JOIN work_items wi ON wi.id=o.id
    LEFT JOIN work_item_executions x ON x.id=(SELECT nx.id FROM work_item_executions nx WHERE nx.work_item_id=wi.id ORDER BY nx.created_at DESC,nx.id DESC LIMIT 1)
    LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
  WHERE wi.type IN ('task','decision') AND (?6 IS NULL OR 'mason' IN (SELECT value FROM json_each(?6)))
    AND (x.id IS NOT NULL OR (wi.campaign_id IS NOT NULL AND wi.campaign_role GLOB 's[0-9]*'))
  UNION ALL
  SELECT 'sidekick',COALESCE(t.task_state,t.status_snapshot),t.background_task_id,'task',o.agent_id
    FROM task_ids o CROSS JOIN manager_task t USING(background_task_id)
  WHERE NOT EXISTS(SELECT 1 FROM work_item_executions x WHERE x.background_task_id=t.background_task_id)
    AND (?6 IS NULL OR 'sidekick' IN (SELECT value FROM json_each(?6)))
  UNION ALL
  SELECT 'sidekick',CASE w.state WHEN 'open' THEN 'running' WHEN 'done' THEN 'answered' WHEN 'session_ended' THEN 'lost' ELSE COALESCE(w.state,s.status) END,NULL,'sidekick',o.agent_id
    FROM sidekick_ids o CROSS JOIN agent_sidekick_work s USING(request_id) LEFT JOIN awaited_work w ON w.module_id='prefrontal' AND w.work_key=s.request_id
  WHERE (?6 IS NULL OR 'sidekick' IN (SELECT value FROM json_each(?6)))
  UNION ALL
  SELECT CASE c.consult_kind WHEN 'spec' THEN 'spec_campaign' ELSE 'consult' END,
    CASE WHEN cp.paused_at IS NOT NULL THEN 'paused'
      WHEN c.consult_kind='spec' AND c.phase='dispatch' AND EXISTS (
      SELECT 1 FROM campaign p JOIN work_graph_mint m ON m.campaign_id=p.campaign_id AND m.revision=p.spec_rounds_used
        JOIN work_items epic ON epic.id=m.epic_id
      WHERE p.campaign_id=c.consult_id AND epic.status NOT IN ('done','cancelled')
        AND EXISTS(SELECT 1 FROM work_items wi WHERE wi.campaign_id=c.consult_id AND wi.parent_id=m.epic_id AND wi.status='cancelled')
        AND NOT EXISTS(SELECT 1 FROM work_items wi WHERE wi.campaign_id=c.consult_id AND wi.parent_id=m.epic_id AND wi.status NOT IN ('done','cancelled')))
      THEN 'awaiting_owner'
      WHEN c.consult_kind='spec' AND c.phase IN ('fanout','merge') AND EXISTS(
        SELECT 1 FROM campaign p WHERE p.campaign_id=c.consult_id AND p.holding_reason='escalation_parked')
      THEN 'awaiting_owner' ELSE c.phase END,NULL,c.consult_kind,o.agent_id
    FROM consult_ids o CROSS JOIN consult c USING(consult_id)
    LEFT JOIN consult_pause cp ON cp.consult_id=c.consult_id AND cp.resumed_at IS NULL
  WHERE c.parent_consult_id IS NULL AND (?6 IS NULL OR (CASE c.consult_kind WHEN 'spec' THEN 'spec_campaign' ELSE 'consult' END) IN (SELECT value FROM json_each(?6)))
)
