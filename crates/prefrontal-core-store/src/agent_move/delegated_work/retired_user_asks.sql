WITH owner_sessions(session) AS (
    SELECT session FROM session_owner WHERE agent_id = ?1
    UNION
    SELECT substr(bound_session, length(harness) + 2) FROM session_scope INDEXED BY session_scope_agent_idx
    WHERE agent_id = ?1 AND instr(bound_session, harness || ':') = 1
), owned_asks(request_id) AS (
    SELECT request_id FROM ask_requests INDEXED BY ask_requests_retired_owner_pending_idx
    WHERE recipient_kind = 'user' AND COALESCE(head_agent_id, asker_agent_id) = ?1
      AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
      AND consumed_at IS NULL
    UNION
    SELECT a.request_id FROM owner_sessions AS s
    CROSS JOIN ask_requests AS a INDEXED BY ask_requests_user_asker_pending_idx ON a.asker_session_id = s.session
    WHERE a.recipient_kind = 'user' AND a.head_agent_id IS NULL AND a.asker_agent_id IS NULL
      AND a.answered_at IS NULL AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL
      AND a.consumed_at IS NULL
    UNION
    SELECT a.request_id FROM work_owner AS o INDEXED BY work_owner_agent
    CROSS JOIN ask_requests AS a INDEXED BY ask_requests_user_task_pending_idx ON a.task_id = o.id
    WHERE o.agent_id = ?1 AND o.kind IN ('task','consult')
      AND a.recipient_kind = 'user' AND a.head_agent_id IS NULL AND a.asker_agent_id IS NULL
      AND a.answered_at IS NULL AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL
      AND a.consumed_at IS NULL
)
SELECT a.request_id, a.asker_session_id FROM owned_asks AS o
JOIN ask_requests AS a ON a.request_id = o.request_id
ORDER BY a.request_id
