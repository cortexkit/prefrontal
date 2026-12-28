CREATE INDEX IF NOT EXISTS inbox_head_catalog_run_idx ON inbox_attempt(
    target_id, residence_epoch, adapter, runner_run_id, attempt_id
) WHERE target_kind='head' AND sending_at_ms IS NOT NULL AND runner_run_id IS NOT NULL;
