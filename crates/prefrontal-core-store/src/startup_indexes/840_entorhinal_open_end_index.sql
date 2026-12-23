CREATE INDEX IF NOT EXISTS entorhinal_session_sync_open_end
    ON entorhinal_session_sync(op, background_task_id) WHERE outcome IS NULL;
