-- Candidate indexes inspect legacy payload-bearing rows. Build them only in
-- an explicit maintenance step, never on the boot path or in a mover batch.
CREATE INDEX IF NOT EXISTS manager_task_archive_quiet_pending ON manager_task(time_updated,background_task_id)
WHERE finalized_at IS NOT NULL AND
 ((substrate_run_json IS NOT NULL AND substrate_run_archive_sha256 IS NULL) OR routing_json IS NOT NULL OR initial_prompt_json IS NOT NULL);
DROP INDEX IF EXISTS manager_task_archive_pending;
CREATE INDEX IF NOT EXISTS delivery_snapshot_archive_pending ON delivery_snapshot(work_item_id,execution_generation)
WHERE internal_docs_archive_json IS NULL AND internal_docs_json != '[]';
CREATE INDEX IF NOT EXISTS manager_task_archive_present ON manager_task(background_task_id)
WHERE substrate_run_archive_sha256 IS NOT NULL OR routing_archive_sha256 IS NOT NULL OR initial_prompt_archive_sha256 IS NOT NULL;
CREATE INDEX IF NOT EXISTS delivery_snapshot_archive_present ON delivery_snapshot(work_item_id,execution_generation)
WHERE internal_docs_archive_json IS NOT NULL;
