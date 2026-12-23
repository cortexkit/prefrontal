WITH tasks AS (
    SELECT t.*, CASE WHEN json_valid(t.model_json) THEN t.model_json END AS model,
       CASE WHEN json_valid(t.worktree_json) THEN t.worktree_json END AS tree,
       COALESCE(t.substrate_run_scan_json,t.substrate_run_json) AS runs
    FROM manager_task t
    WHERE (t.parent_project_id=?1 AND t.parent_project_id_provisional=0)
       OR (json_extract(CASE WHEN json_valid(t.worktree_json) THEN t.worktree_json END,'$.projectId')=?1
           AND json_extract(CASE WHEN json_valid(t.worktree_json) THEN t.worktree_json END,'$.projectIdProvisional')=0)
), mason AS (
    SELECT COALESCE(json_extract(model,'$.runner.module'),
             CASE substrate WHEN 'thalamus-opencode' THEN 'thalamus-harness' ELSE COALESCE(substrate,'broca') END) AS runner,
       COALESCE(json_extract(model,'$.runner.harness'),json_extract(model,'$.runner.module'),
             CASE WHEN substrate IN ('thalamus-opencode','thalamus-harness') THEN 'opencode' ELSE COALESCE(substrate,'broca') END) AS harness,
       t.session_id, COALESCE(json_extract(tree,'$.path'),t.parent_directory,'') AS workdir,
       t.finalized_at IS NOT NULL AND COALESCE(t.task_state,'') IN ('completed','cancelled','error','interrupt') AS finished,
       CASE WHEN json_valid(runs) THEN runs END AS runs
    FROM tasks t
    WHERE CASE WHEN json_extract(tree,'$.projectId') IS NOT NULL THEN
      json_extract(tree,'$.projectId')=?1 AND json_extract(tree,'$.projectIdProvisional')=0
      ELSE t.parent_project_id=?1 AND t.parent_project_id_provisional=0 END
      AND COALESCE(t.terminal_reason,'') NOT IN ('session_deleted','scope_owner_mismatch')
), requests AS (
    SELECT w.request_id, w.session_id, w.status IN ('answered','failed','lost','cancelled','timed_out') AS finished
    FROM agent_sidekick_work w
    WHERE COALESCE(w.caller_project_id, (
        -- The job start snapshots the project; the agent's current project is not proof.
        SELECT json_extract(f.body_json,'$.project_id') FROM attribution_fact f
        WHERE f.subject_key=json_object('id',w.request_id,'job_kind','sidekick','kind','job')
          AND f.supersedes IS NULL
    ))=?1
), lanes AS (
    SELECT s.session_id, r.finished,
      CASE WHEN json_valid(s.model_json) THEN s.model_json END AS model,
      CASE WHEN json_valid(s.resume_json) THEN s.resume_json END AS resume
    FROM requests r JOIN agent_sidekick_task_session s USING(request_id)
), attempts AS (
    SELECT a.session_id, a.settled_at IS NOT NULL AND c.phase IN ('done','failed','superseded') AS finished,
      CASE WHEN json_valid(a.registry_context_json) THEN a.registry_context_json END AS context,
      COALESCE(c.caller_directory,'') AS directory
    FROM consult c JOIN llm_attempt a USING(consult_id)
    WHERE c.caller_project_id=?1 AND c.caller_project_id_provisional=0
      AND a.phase NOT IN ('classify','gather')
), chats(runner,harness,session,workdir,finished) AS (
    SELECT runner,harness,session_id,workdir,finished FROM mason
    UNION ALL
    SELECT runner,harness,json_extract(h.value,'$.raw_session'),workdir,finished
      FROM mason JOIN json_each(mason.runs,'$.session_executions') h ON h.type='object'
    UNION ALL
    SELECT COALESCE(json_extract(model,'$.runner.module'),json_extract(resume,'$.route.runner.module'),'broca'),
      COALESCE(json_extract(model,'$.runner.harness'), json_extract(model,'$.runner.module'),
               json_extract(resume,'$.route.runner.harness'),json_extract(resume,'$.route.runner.module'),'broca'),
      session_id,COALESCE(json_extract(resume,'$.root'),''),finished FROM lanes
    UNION ALL
    SELECT 'broca','broca',r.session_id,'',r.finished FROM requests r
      WHERE NOT EXISTS (SELECT 1 FROM agent_sidekick_task_session s
                        WHERE s.request_id=r.request_id AND s.session_id=r.session_id)
    UNION ALL
    SELECT COALESCE(json_extract(context,'$.workerPlacement.module'),'broca'),
      COALESCE(json_extract(context,'$.workerPlacement.harness'),'broca'), session_id,
      COALESCE(NULLIF(json_extract(context,'$.repositoryReadCheckout'),''),directory),finished FROM attempts
), normalized AS (
    SELECT runner,harness, CASE WHEN session LIKE 'alfonso:%' THEN substr(session,9) ELSE session END AS session,
       workdir, finished FROM chats WHERE runner<>'' AND harness<>'' AND typeof(session)='text' AND session<>''
)
SELECT runner,harness,session,MIN(workdir),MIN(finished)
FROM normalized n
WHERE NOT EXISTS (SELECT 1 FROM runner_head_binding h WHERE h.native_session=n.session)
  AND NOT EXISTS (SELECT 1 FROM runner_session_release r WHERE r.session_id=n.session AND r.run_id=''
    AND r.runner=n.runner AND r.harness=n.harness AND r.finished_at_ms IS NOT NULL
    AND r.outcome IN ('pending','deleted','absent','expired'))
GROUP BY runner,harness,session
ORDER BY runner,harness,session;
