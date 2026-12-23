-- Build after startup so opening the store does not scan runner history.
CREATE INDEX IF NOT EXISTS owned_execution_runner_live_idx
ON owned_execution_runner(session_id, run_id)
WHERE state IN ('active','paused','waiting') AND ended_at_ms IS NULL;
