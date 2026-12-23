WITH owners(agent_id) AS (SELECT value FROM json_each(?1)), visible(kind,agent_id) AS (
  SELECT 'mason',o.agent_id FROM owners a CROSS JOIN work_owner o INDEXED BY work_owner_agent ON o.agent_id=a.agent_id AND o.kind='item'
  WHERE EXISTS(SELECT 1 FROM work_items wi INDEXED BY ownership_item_visibility WHERE wi.id=o.id AND wi.type IN ('task','decision')
    AND (EXISTS(SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id)
      OR (wi.campaign_id IS NOT NULL AND wi.campaign_role GLOB 's[0-9]*')))
  UNION ALL
  SELECT 'sidekick',o.agent_id FROM owners a CROSS JOIN work_owner o INDEXED BY work_owner_agent ON o.agent_id=a.agent_id AND o.kind='task'
  WHERE NOT EXISTS(SELECT 1 FROM work_item_executions x WHERE x.background_task_id=o.id)
    AND EXISTS(SELECT 1 FROM manager_task t WHERE t.background_task_id=o.id)
  UNION ALL
  SELECT 'sidekick',s.agent_id FROM owners a CROSS JOIN agent_sidekick_work s ON s.agent_id=a.agent_id
  UNION ALL
  SELECT CASE c.consult_kind WHEN 'spec' THEN 'spec_campaign' ELSE 'consult' END,o.agent_id
    FROM owners a CROSS JOIN work_owner o INDEXED BY work_owner_agent ON o.agent_id=a.agent_id AND o.kind='consult'
    CROSS JOIN consult c INDEXED BY ownership_consult_visibility ON c.consult_id=o.id
  WHERE c.parent_consult_id IS NULL
)
SELECT kind,count(*) FROM visible GROUP BY kind;
