SELECT EXISTS (
    SELECT 1 FROM manager_task_result r JOIN manager_task t USING(background_task_id)
    WHERE r.background_task_id=?1 AND r.snapshot_error IS NULL
      AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)
) OR m.accepted_submission_run_id IS NOT NULL,
    CASE WHEN h.run_observation_json ->> '$.ended_run.runId' = m.accepted_submission_run_id
           AND h.run_observation_json ->> '$.ended_run.state' = 'completed'
           AND h.run_observation_json ->> '$.active_run_id' IS NULL
           AND h.run_observation_json ->> '$.latest_run_id' = m.accepted_submission_run_id
         THEN h.run_observation_json ->> '$.ended_run.sinceMs'
         WHEN r.run_id = m.accepted_submission_run_id AND r.state = 'completed'
         THEN r.ended_at_ms END
FROM manager_task t
LEFT JOIN manager_task_mason_recovery m USING(background_task_id)
LEFT JOIN manager_task_run_heartbeat h USING(background_task_id)
LEFT JOIN owned_execution_runner r ON r.session_id = t.session_id
WHERE t.background_task_id=?1;
