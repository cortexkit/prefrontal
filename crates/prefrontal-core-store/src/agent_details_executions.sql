-- Enrich only the selected page, using indexed item/task/consult/campaign keys.
WITH requested AS (
  SELECT CAST(key AS INTEGER) AS ordinal,
    json_extract(value,'$.source') AS source, json_extract(value,'$.id') AS id
  FROM json_each(?1)
), tasks AS (
  SELECT r.ordinal, t.substrate, t.model_json, t.session_id AS session,
    COALESCE(t.substrate_run_scan_json,t.substrate_run_json) AS runs, x.created_at AS at, x.id AS tie, 0 AS attempt, t.background_task_id AS task_id,
    t.worktree_json,t.parent_directory
  FROM requested r JOIN work_item_executions x ON x.work_item_id=r.id
  JOIN manager_task t ON t.background_task_id=x.background_task_id
  WHERE r.source='work_item'
  UNION ALL
  SELECT r.ordinal,t.substrate,t.model_json,t.session_id,COALESCE(t.substrate_run_scan_json,t.substrate_run_json),t.time_created,t.background_task_id,0,t.background_task_id,
    t.worktree_json,t.parent_directory
  FROM requested r JOIN manager_task t ON t.background_task_id=r.id WHERE r.source='task'
), executions AS (
  SELECT ordinal, COALESCE(CASE WHEN json_valid(model_json) THEN json_extract(model_json,'$.runner.module') END,
      CASE substrate WHEN 'thalamus-opencode' THEN 'thalamus-harness' ELSE COALESCE(substrate,'broca') END) AS runner,
      session,runs,at,tie,attempt,NULL AS task_position,task_id,
      COALESCE(CASE WHEN json_valid(model_json) THEN COALESCE(json_extract(model_json,'$.runner.harness'),json_extract(model_json,'$.runner.module')) END,
        CASE WHEN substrate IN ('thalamus-opencode','thalamus-harness') THEN 'opencode' ELSE COALESCE(substrate,'broca') END) AS harness,
      COALESCE(NULLIF(json_extract(CASE WHEN json_valid(worktree_json) THEN worktree_json END,'$.path'),''),
         NULLIF(parent_directory,'')) AS project_root,
       NULL AS stored_route, NULL AS resume_route, NULL AS route_key FROM tasks
  UNION ALL
   SELECT r.ordinal,COALESCE(CASE WHEN json_valid(s.model_json) THEN json_extract(s.model_json,'$.runner.module') END,
       json_extract(s.resume_json,'$.route.runner.module'),'broca'),s.session_id,NULL,s.task_position,s.session_id,COALESCE(s.session_order,0),s.task_position,NULL,
     COALESCE(CASE WHEN json_valid(s.model_json) THEN COALESCE(json_extract(s.model_json,'$.runner.harness'),json_extract(s.model_json,'$.runner.module')) END,
       json_extract(s.resume_json,'$.route.runner.harness'),json_extract(s.resume_json,'$.route.runner.module'),'broca'),
      NULLIF(json_extract(s.resume_json,'$.root'),''),
      CASE WHEN json_valid(s.model_json) THEN s.model_json -> '$.route' END,
      s.resume_json -> '$.route.model',
      CASE WHEN json_valid(s.model_json) THEN s.model_json -> '$.routeKey' END
   FROM requested r JOIN agent_sidekick_task_session s ON s.request_id=r.id
   JOIN agent_sidekick_work w ON w.request_id=s.request_id AND w.agent_id IS NOT NULL
  WHERE r.source IN ('sidekick','sidekick_legacy')
  UNION ALL
   SELECT r.ordinal,'broca',s.session_id,NULL,NULL,s.request_id,0,NULL,NULL,'broca',NULL,NULL,NULL,NULL
   FROM requested r JOIN agent_sidekick_work s ON s.request_id=r.id
   WHERE r.source IN ('sidekick','sidekick_legacy') AND s.agent_id IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM agent_sidekick_task_session t
      WHERE t.request_id=s.request_id AND t.session_id=s.session_id)
  UNION ALL
  SELECT r.ordinal,COALESCE(CASE WHEN json_valid(a.registry_context_json) THEN json_extract(a.registry_context_json,'$.workerPlacement.module') END,'broca'),a.session_id,
    CASE WHEN json_valid(a.registry_context_json) THEN
      json_object('run_id',json_extract(a.registry_context_json,'$.brocaSend.receipt.run_id')) END,
    a.created_at,a.attempt_id,0,NULL,NULL,COALESCE(CASE WHEN json_valid(a.registry_context_json) THEN json_extract(a.registry_context_json,'$.workerPlacement.harness') END,'broca'),
    COALESCE(NULLIF(json_extract(CASE WHEN json_valid(a.registry_context_json) THEN a.registry_context_json END,'$.repositoryReadCheckout'),''),
      NULLIF(json_extract(CASE WHEN json_valid(a.registry_context_json) THEN a.registry_context_json END,'$.gatherRoot'),''),
       NULLIF(c.caller_directory,'')),NULL,NULL,NULL
  FROM requested r JOIN llm_attempt a ON a.consult_id=r.id
  LEFT JOIN consult c ON c.consult_id=a.consult_id
  WHERE r.source IN ('verdict','campaign')
), selected AS MATERIALIZED (
   SELECT ordinal,runner,session,task_position,harness,task_id,project_root,at,attempt,tie,
     stored_route,resume_route,route_key,
    (
      SELECT json_object(
        'run_id', parsed.doc -> '$.run_id',
        'mason_initial_run_id', parsed.doc -> '$.mason_initial_run_id',
        'active_run_id', parsed.doc -> '$.active_run_id',
        'latest_run_id', parsed.doc -> '$.latest_run_id',
        'mason_run_anchors', parsed.doc -> '$.mason_run_anchors',
        'session_executions', parsed.doc -> '$.session_executions',
        -- Only keys contribute to the execution list. Send bodies can be megabytes.
        'run_sends', json((SELECT json_group_object(key, NULL)
          FROM json_each(parsed.doc, '$.run_sends') WHERE typeof(key)='text'))
      )
      -- Keep strict validation (jsonb also accepts JSON5). LIMIT with the outer
      -- WHERE prevents flattening, so the projection shares one JSONB conversion.
      FROM (SELECT jsonb(CASE WHEN json_valid(runs) THEN runs END) AS doc LIMIT 1) AS parsed
      WHERE json_type(parsed.doc)='object'
    ) AS run_fields
  FROM executions WHERE runner <> '' AND session IS NOT NULL AND session <> ''
)
SELECT ordinal,runner,session,e.run_fields,
  task_position,h.run_observation_json,harness,e.task_id,
  (
    SELECT json_group_array(candidate.raw_session)
    FROM (
      SELECT e.session AS raw_session
      UNION ALL
      SELECT CASE WHEN history.type='object' THEN json_extract(history.value,'$.raw_session') END
      FROM json_each(e.run_fields,'$.session_executions') AS history
    ) AS candidate
    -- A settled pending reply means the runner accepted release and will delete
    -- after the active run ends. An unfinished intent or a run cancel is not a release.
    WHERE typeof(candidate.raw_session)='text' AND EXISTS (
      SELECT 1 FROM runner_session_release AS release
      WHERE release.session_id=candidate.raw_session AND release.run_id=''
        AND release.runner=e.runner AND (e.runner='broca' OR release.harness=e.harness)
        AND (e.project_root IS NULL OR release.project_root=e.project_root)
        AND release.finished_at_ms IS NOT NULL AND release.outcome IN ('pending','deleted','absent')
    )
   ) AS released_sessions,e.stored_route,e.resume_route,e.route_key
FROM selected e
LEFT JOIN manager_task_run_heartbeat h ON h.background_task_id=e.task_id
ORDER BY ordinal,at,attempt,tie;
