-- runner_ref is the session reference the runner puts on its run events. It
-- stays NULL on rows opened before this migration until Prefrontal's next startup
-- fills it.
ALTER TABLE quick_sessions ADD COLUMN runner_ref TEXT;
ALTER TABLE quick_sessions ADD COLUMN last_activity_at_ms INTEGER;
-- The position of the last run event applied to the row.
ALTER TABLE quick_sessions ADD COLUMN run_epoch TEXT;
ALTER TABLE quick_sessions ADD COLUMN run_seq INTEGER;
CREATE INDEX quick_sessions_runner_ref ON quick_sessions(runner_ref) WHERE runner_ref IS NOT NULL;
