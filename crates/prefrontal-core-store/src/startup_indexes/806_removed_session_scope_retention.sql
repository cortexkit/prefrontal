CREATE INDEX session_scope_removed_retention_idx ON session_scope(removed_at)
    WHERE kind = 'worker' AND removed_at IS NOT NULL
      AND (task_id IS NOT NULL OR sidekick_session IS NOT NULL);
