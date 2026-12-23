CREATE INDEX IF NOT EXISTS ask_requests_retired_owner_pending_idx
ON ask_requests(COALESCE(head_agent_id, asker_agent_id))
WHERE recipient_kind = 'user'
  AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
  AND consumed_at IS NULL;
