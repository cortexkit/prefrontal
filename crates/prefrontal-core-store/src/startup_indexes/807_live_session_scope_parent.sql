CREATE INDEX session_scope_live_parent_idx ON session_scope(parent_ref)
    WHERE removed_at IS NULL AND parent_ref IS NOT NULL;
