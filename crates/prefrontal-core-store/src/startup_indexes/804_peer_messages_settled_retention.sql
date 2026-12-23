CREATE INDEX peer_messages_settled_retention_idx
    ON peer_messages(COALESCE(discarded_at, delivered_at, read_at));
DROP INDEX IF EXISTS peer_messages_retention_idx;
