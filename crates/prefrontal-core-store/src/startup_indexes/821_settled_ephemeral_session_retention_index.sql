CREATE INDEX IF NOT EXISTS entorhinal_ephemeral_session_settled_retention_idx
ON entorhinal_ephemeral_session(registered_at, session)
WHERE outcome IS NOT NULL;
