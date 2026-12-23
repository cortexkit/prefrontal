SELECT s.agent_id,s.started_at_ms,
  CASE w.state WHEN 'open' THEN 'running' WHEN 'done' THEN 'answered' WHEN 'session_ended' THEN 'lost' ELSE COALESCE(w.state,s.status) END IN ('answered','failed','lost','cancelled','timed_out'),s.session_id,NULL
FROM agent_sidekick_work s LEFT JOIN awaited_work w ON w.module_id='prefrontal' AND w.work_key=s.request_id
 WHERE s.request_id=?1 AND s.agent_id IS NOT NULL
