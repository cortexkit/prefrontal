SELECT owner_id, session_id, run_id, CAST(project_root AS TEXT) AS project_root,
       CAST(runner AS TEXT) AS runner,
       CAST(CASE WHEN runner='broca' THEN runner ELSE COALESCE(harness, runner) END AS TEXT) AS harness
FROM (
    SELECT s.request_id AS owner_id, r.session_id, r.run_id,
           COALESCE(release.project_root, json_extract(journal, '$.root')) AS project_root,
           COALESCE(release.runner, json_extract(journal, '$.route.runner.module'), 'broca') AS runner,
           COALESCE(release.harness, json_extract(journal, '$.route.runner.harness')) AS harness
    FROM owned_execution_runner r INDEXED BY owned_execution_runner_live_idx
    CROSS JOIN (SELECT *, CASE WHEN json_valid(resume_json) THEN resume_json END AS journal
                FROM agent_sidekick_task_session) s ON s.session_id=r.session_id
    CROSS JOIN agent_sidekick_work w ON w.request_id=s.request_id
    LEFT JOIN runner_session_release release ON release.session_id=r.session_id AND release.run_id=''
    WHERE w.status IN ('answered','failed','lost','cancelled','timed_out')
      AND r.state IN ('active','paused','waiting') AND r.ended_at_ms IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM agent_sidekick_task_session live
          JOIN agent_sidekick_work owner USING (request_id)
          WHERE live.session_id=r.session_id
            AND owner.status NOT IN ('answered','failed','lost','cancelled','timed_out')
      )
      AND NOT EXISTS (SELECT 1 FROM manager_task t WHERE t.session_id=r.session_id)
      AND NOT EXISTS (SELECT 1 FROM runner_head_binding h WHERE h.native_session=r.session_id)
      -- A pending release already schedules cancellation for this session.
      AND (release.session_id IS NULL OR release.finished_at_ms IS NOT NULL)
)
WHERE project_root IS NOT NULL AND project_root <> ''
