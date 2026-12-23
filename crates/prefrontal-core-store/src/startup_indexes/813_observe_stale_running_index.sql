CREATE INDEX IF NOT EXISTS observe_runs_stale_running_idx
  ON observe_runs(started_at_ms)
  WHERE state = 'running' AND finished_at_ms IS NULL;
