-- `peer_messages_thread_idx` left out discarded messages, so a conversation that
-- shows them could not use it. This index covers every message of a pair. The
-- old one goes in the same transaction, so a pair always has an index.
CREATE INDEX IF NOT EXISTS peer_messages_pair_idx
ON peer_messages(sender_agent_id, recipient_agent_id, created_at DESC, id DESC);
DROP INDEX IF EXISTS peer_messages_thread_idx;
