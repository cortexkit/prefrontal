CREATE INDEX IF NOT EXISTS peer_inbox_legacy_state_idx
ON peer_messages(to_session_id, to_name, read_at, recipient_project_id, created_at)
WHERE discarded_at IS NULL AND recipient_agent_id IS NULL;

CREATE INDEX IF NOT EXISTS peer_inbox_stamped_state_idx
ON peer_messages(recipient_agent_id, read_at, recipient_project_id, created_at)
WHERE discarded_at IS NULL;
