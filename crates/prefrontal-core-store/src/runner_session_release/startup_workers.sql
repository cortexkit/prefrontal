SELECT owner_id, session_id, run_id, CAST(project_root AS TEXT) AS project_root,
       CAST(runner AS TEXT) AS runner,
       CAST(CASE WHEN runner='broca' THEN runner ELSE COALESCE(harness, runner) END AS TEXT) AS harness
FROM (
    SELECT t.background_task_id AS owner_id, r.session_id, r.run_id,
           COALESCE(NULLIF(json_extract(CASE WHEN json_valid(t.worktree_json) THEN t.worktree_json END, '$.path'), ''),
                    t.parent_directory, '') AS project_root,
           COALESCE(NULLIF(json_extract(model, '$.runner.module'), ''),
               CASE WHEN t.substrate='thalamus-opencode' THEN 'thalamus-harness' ELSE 'broca' END) AS runner,
           COALESCE(json_extract(model, '$.runner.harness'),
               CASE WHEN json_extract(model, '$.runner.module') IS NULL AND t.substrate='thalamus-opencode' THEN 'opencode' END) AS harness
    FROM owned_execution_runner r INDEXED BY owned_execution_runner_live_idx
    CROSS JOIN (SELECT *, CASE WHEN json_valid(model_json) THEN model_json END AS model FROM manager_task) t
      ON t.session_id=r.session_id
    WHERE t.task_state IN ('completed','cancelled','error','interrupt')
      AND r.state IN ('active','paused','waiting') AND r.ended_at_ms IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM manager_task live WHERE live.session_id=r.session_id
            AND COALESCE(live.task_state,'') NOT IN ('completed','cancelled','error','interrupt')
      )
      AND NOT EXISTS (SELECT 1 FROM runner_head_binding h WHERE h.native_session=r.session_id)
      AND COALESCE(t.terminal_reason, '') NOT IN ('session_deleted','scope_owner_mismatch')
      AND json_extract(CASE WHEN json_valid(t.substrate_run_json) THEN t.substrate_run_json END, '$.wal_newer_writer') IS NULL
      AND COALESCE(json_extract(CASE WHEN json_valid(t.substrate_run_json) THEN t.substrate_run_json END, '$.scope_send_refusal.code'), '') <> 'scope_owner_mismatch'
)
