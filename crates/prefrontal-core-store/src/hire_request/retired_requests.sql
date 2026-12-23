SELECT request_key FROM hire_requests INDEXED BY idx_hire_requests_agent
WHERE agent_id=?1 AND (state IN ('pending','failed') OR
    (claim_key IS NOT NULL AND claim_released_at_ms IS NULL))
  AND EXISTS (SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IN ('retired','deleted'))
