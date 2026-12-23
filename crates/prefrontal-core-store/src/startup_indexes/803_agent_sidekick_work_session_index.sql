CREATE INDEX agent_sidekick_work_session_idx ON agent_sidekick_work(session_id)
    WHERE session_id IS NOT NULL;
