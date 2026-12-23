-- Seek to the cursor in each owner index, then merge the narrow candidates.
-- Their sort times are the source rows' creation (or sidekick start) times.
WITH item_candidates AS (
  SELECT o.id,o.agent_id,o.created_at AS sort_at,'mason' AS kind,'item' AS source
  FROM work_owner o INDEXED BY work_owner_agent
  WHERE o.agent_id=json_extract(?1,'$[0]') AND o.kind='item'
    AND o.created_at<=COALESCE(?2,9223372036854775807)
    AND (?6 IS NULL OR 'mason' IN (SELECT value FROM json_each(?6)))
    AND EXISTS(SELECT 1 FROM work_items wi INDEXED BY ownership_item_visibility WHERE wi.id=o.id AND wi.type IN ('task','decision')
      AND (EXISTS(SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id)
        OR (wi.campaign_id IS NOT NULL AND wi.campaign_role GLOB 's[0-9]*')))
    AND (?2 IS NULL OR (o.created_at,'mason',o.id)<(?2,?3,?4))
  ORDER BY o.created_at DESC,o.id DESC LIMIT ?5
), task_candidates AS (
  SELECT o.id,o.agent_id,o.created_at AS sort_at,'sidekick' AS kind,'task' AS source
  FROM work_owner o INDEXED BY work_owner_agent
  WHERE o.agent_id=json_extract(?1,'$[0]') AND o.kind='task'
    AND o.created_at<=COALESCE(?2,9223372036854775807)
    AND (?6 IS NULL OR 'sidekick' IN (SELECT value FROM json_each(?6)))
    AND NOT EXISTS(SELECT 1 FROM work_item_executions x WHERE x.background_task_id=o.id)
    AND (?2 IS NULL OR (o.created_at,'sidekick',o.id)<(?2,?3,?4))
  ORDER BY o.created_at DESC,o.id DESC LIMIT ?5
), consult_candidates AS (
  -- Separate the two kinds so an equal-time cursor uses the same kind/id order
  -- as the final merge without sorting an agent's entire consult history.
  SELECT * FROM (
    SELECT o.id,o.agent_id,o.created_at AS sort_at,'consult' AS kind,'consult' AS source
    FROM work_owner o INDEXED BY work_owner_agent
    WHERE o.agent_id=json_extract(?1,'$[0]') AND o.kind='consult'
      AND o.created_at<=COALESCE(?2,9223372036854775807)
      AND (?6 IS NULL OR 'consult' IN (SELECT value FROM json_each(?6)))
      AND EXISTS(SELECT 1 FROM consult c INDEXED BY ownership_consult_visibility WHERE c.consult_id=o.id AND c.parent_consult_id IS NULL AND c.consult_kind!='spec')
      AND (?2 IS NULL OR (o.created_at,'consult',o.id)<(?2,?3,?4))
    ORDER BY o.created_at DESC,o.id DESC LIMIT ?5
  ) UNION ALL SELECT * FROM (
    SELECT o.id,o.agent_id,o.created_at AS sort_at,'spec_campaign' AS kind,'consult' AS source
    FROM work_owner o INDEXED BY work_owner_agent
    WHERE o.agent_id=json_extract(?1,'$[0]') AND o.kind='consult'
      AND o.created_at<=COALESCE(?2,9223372036854775807)
      AND (?6 IS NULL OR 'spec_campaign' IN (SELECT value FROM json_each(?6)))
      AND EXISTS(SELECT 1 FROM consult c INDEXED BY ownership_consult_visibility WHERE c.consult_id=o.id AND c.parent_consult_id IS NULL AND c.consult_kind='spec')
      AND (?2 IS NULL OR (o.created_at,'spec_campaign',o.id)<(?2,?3,?4))
    ORDER BY o.created_at DESC,o.id DESC LIMIT ?5
  )
), sidekick_candidates AS (
  SELECT s.request_id AS id,s.agent_id,s.started_at_ms AS sort_at,'sidekick' AS kind,'sidekick' AS source
  FROM agent_sidekick_work s INDEXED BY agent_sidekick_owner_history
  WHERE s.agent_id=json_extract(?1,'$[0]') AND s.started_at_ms<=COALESCE(?2,9223372036854775807)
    AND (?6 IS NULL OR 'sidekick' IN (SELECT value FROM json_each(?6)))
    AND (?2 IS NULL OR (s.started_at_ms,'sidekick',s.request_id)<(?2,?3,?4))
  ORDER BY s.started_at_ms DESC,s.request_id DESC LIMIT ?5
), page AS MATERIALIZED (
  SELECT * FROM item_candidates
  UNION ALL SELECT * FROM task_candidates o
    WHERE EXISTS(SELECT 1 FROM manager_task t WHERE t.background_task_id=o.id)
  UNION ALL SELECT * FROM sidekick_candidates
  UNION ALL SELECT * FROM consult_candidates
  ORDER BY sort_at DESC,kind DESC,id DESC LIMIT ?5
), item_ids AS (
  SELECT id,agent_id FROM page WHERE source='item'
), task_ids AS (
  SELECT id AS background_task_id,agent_id FROM page WHERE source='task'
), sidekick_ids AS (
  SELECT id AS request_id,agent_id FROM page WHERE source='sidekick'
), consult_ids AS (
  SELECT id AS consult_id,agent_id FROM page WHERE source='consult'
)
