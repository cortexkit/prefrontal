WITH RECURSIVE owner_sessions(session) AS (
  SELECT json_extract(residence_address_json,'$.session') FROM agent WHERE agent_id=?1
  UNION SELECT json_extract(residence_address_json,'$.lineage') FROM agent WHERE agent_id=?1
  UNION SELECT bound_session FROM session_scope WHERE agent_id=?1
  UNION SELECT t.session_id FROM manager_task t INDEXED BY manager_task_child_session_idx
    JOIN owner_sessions s ON t.parent_session_id=s.session
), closed AS (
  SELECT request_id,COALESCE(answered_at,canceled_at,auto_proceeded_at) AS closed_at
  FROM ask_requests INDEXED BY agent_details_closed_ask_head_idx
  WHERE recipient_kind='user' AND head_agent_id=?1
    AND (answered_at IS NOT NULL OR canceled_at IS NOT NULL OR auto_proceeded_at IS NOT NULL)
  UNION ALL
  SELECT request_id,COALESCE(answered_at,canceled_at,auto_proceeded_at) AS closed_at
  FROM ask_requests INDEXED BY agent_details_closed_ask_session_idx
  WHERE recipient_kind='user' AND head_agent_id IS NULL
    AND asker_session_id IN (SELECT session FROM owner_sessions)
    AND (answered_at IS NOT NULL OR canceled_at IS NOT NULL OR auto_proceeded_at IS NOT NULL)
), page AS MATERIALIZED (
  SELECT request_id,closed_at FROM closed
  WHERE ?2 IS NULL OR (closed_at,request_id)<(?2,?3)
  ORDER BY closed_at DESC,request_id DESC LIMIT ?4
)
SELECT a.request_id,a.question,
  CASE WHEN a.answered_at IS NOT NULL THEN 'answered'
       WHEN a.canceled_at IS NOT NULL THEN 'dismissed' ELSE 'expired' END,
  CASE WHEN a.answered_at IS NOT NULL THEN a.answer END,p.closed_at,
  CASE WHEN json_valid(d.action_json) THEN json_extract(d.action_json,'$.words.question') END,
  a.revision
FROM page p JOIN ask_requests a ON a.request_id=p.request_id
LEFT JOIN hire_decisions d ON d.ask_id=a.request_id AND a.purpose='hire_decision'
ORDER BY p.closed_at DESC,p.request_id DESC
