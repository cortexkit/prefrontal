-- Only candidate-selection metadata crosses the store boundary. In particular,
-- immutable request payloads, prompts, routing plans and tools stay on disk.
-- The caller substitutes the inline or archive-scan expression for __RUN_JSON__.
-- __RETRY_JSON__ keeps legacy retry metadata only when its separate table is absent.
SELECT background_task_id, substrate, agent, task_state, started_at, time_created,
       progress_json,
       json_object(
           '_core_archive_projection', 1,
           'active_run_id', active_run_id,
           'latest_run_id', latest_run_id,
           'queued_send_ids', json(COALESCE(run -> '$.queued_send_ids', '[]')),
           'abort_initiated', json(CASE WHEN abort_initiated THEN 'true' ELSE 'false' END),
           'mason_run_anchors', json(COALESCE(run -> '$.mason_run_anchors', '{}')),
           'mason_submissions', json(COALESCE(run -> '$.mason_submissions', '{}')),
           'mason_report_retries', __RETRY_JSON__,
           'mason_initial_run_id', json_extract(run, '$.mason_initial_run_id'),
           'mason_initial_started_at', json_extract(run, '$.mason_initial_started_at'),
           'mason_submit_tool', json(COALESCE(NULLIF(run -> '$.mason_submit_tool', 'null'),
               CASE WHEN json_extract(run, '$.last_send.request.structured_output.mode') = 'submit_tool'
                    OR EXISTS (
                        SELECT 1 FROM json_each(run, '$.run_sends') send
                        WHERE send.key = COALESCE(latest_run_id, active_run_id)
                          AND json_extract(send.value, '$.request.structured_output.mode') = 'submit_tool'
                    ) THEN 'true' ELSE 'false' END))
       )
FROM (
    SELECT t.background_task_id, substrate, agent, task_state, started_at, time_created,
           progress_json, o.active_run_id, o.latest_run_id,
           CASE WHEN o.run_observation_json IS NOT NULL THEN o.abort_initiated
                WHEN json_valid(__RUN_JSON__) THEN json_extract(__RUN_JSON__,'$.abort_initiated') END AS abort_initiated,
           CASE WHEN json_valid(__RUN_JSON__) THEN __RUN_JSON__ ELSE '{}' END AS run
    FROM manager_task t JOIN manager_task_run_observation o USING(background_task_id)
    WHERE recovery_state != 'terminal'
      AND task_state NOT IN ('completed','error','cancelled','interrupt')
      AND task_state IN ('running','starting') AND agent = 'mason'
)
ORDER BY time_created;
