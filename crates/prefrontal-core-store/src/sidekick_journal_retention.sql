WITH candidate AS MATERIALIZED (
    SELECT s.resume_json,
           CASE WHEN p.request_id IS NULL THEN s.progress_json ELSE p.progress_json END AS progress_json,
           CASE WHEN json_valid(s.resume_json) THEN s.resume_json END AS journal
    FROM agent_sidekick_task_session s
    JOIN agent_sidekick_work w USING (request_id)
    LEFT JOIN agent_sidekick_session_progress p USING (request_id, session_id)
    WHERE s.request_id=?1 AND s.session_id=?2
      AND s.journal_retention=1
      AND w.ended_at_ms IS NOT NULL
      AND w.status IN ('answered','failed','lost','cancelled','timed_out')
      -- Boot can mark a detail row lost before resuming the still-open request.
      AND NOT EXISTS (SELECT 1 FROM awaited_work a
                      WHERE a.module_id='prefrontal' AND a.work_key=?1 AND a.state='open')
      AND (w.agent_id IS NULL OR w.started_at_ms < ?3 OR EXISTS (
          SELECT 1 FROM attribution_backfill WHERE phase='runs' AND completed=1
      ))
      -- Until project repair saves its window, any module row could fall in it.
      AND (w.module_id IS NULL OR EXISTS (
          SELECT 1 FROM attribution_project_repair p WHERE p.id=1
          AND (p.sidekick_completed=1 OR w.started_at_ms NOT BETWEEN p.since_ms AND p.since_ms+?4)
      ))
      AND NOT EXISTS (SELECT 1 FROM owned_execution_runner o WHERE o.session_id=?2
                      AND o.ended_at_ms IS NULL AND o.state IN ('active','paused','waiting'))
      -- Require a settled session release, not a run cancel, policy expiry,
      -- refusal or accepted-but-pending release. Match the journal root when known.
      AND EXISTS (
          SELECT 1 FROM runner_session_release r
          WHERE r.session_id=?2 AND r.run_id='' AND r.reason='request_finished'
            AND r.requested_at_ms >= w.started_at_ms
            AND r.finished_at_ms IS NOT NULL AND r.outcome IN ('deleted','absent')
            AND r.project_root=COALESCE(NULLIF(json_extract(
                CASE WHEN json_valid(s.resume_json) THEN s.resume_json END, '$.root'), ''),
                r.project_root)
      )
), projected AS (
    SELECT resume_json, progress_json, CASE
           WHEN NULLIF(journal->>'$.root','') IS NOT NULL AND journal->>'$.route' IS NOT NULL
             THEN json_object('root', journal->'$.root', 'route', journal->'$.route')
           WHEN NULLIF(journal->>'$.root','') IS NOT NULL
             THEN json_object('root', journal->'$.root')
           WHEN journal->>'$.route' IS NOT NULL THEN json_object('route', journal->'$.route')
           END AS compact_resume
    FROM candidate
)
SELECT compact_resume, progress_json, resume_json IS compact_resume FROM projected;
