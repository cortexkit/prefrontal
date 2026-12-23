SELECT request_id FROM agent_sidekick_work INDEXED BY ownership_live_sidekicks
WHERE status NOT IN ('answered','failed','lost','cancelled','timed_out')
   AND status IN ('pending','running','interrupted') AND agent_id IS NOT NULL
UNION
 SELECT work_key FROM awaited_work WHERE module_id='prefrontal' AND state='open'
UNION
SELECT execution_id FROM owned_execution_stall WHERE kind='sidekick'
