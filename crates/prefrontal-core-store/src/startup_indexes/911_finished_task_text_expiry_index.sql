-- Finished tasks that still have a text to delete, by the folder whose settings
-- say how long, oldest first. A row leaves the index when its texts are deleted.
CREATE INDEX IF NOT EXISTS manager_task_text_expiry_idx ON manager_task(
  CASE WHEN json_valid(worktree_json) AND json_type(worktree_json,'$.repoRoot')='text' THEN json_extract(worktree_json,'$.repoRoot') ELSE COALESCE(parent_directory,'') END,
  COALESCE(completed_at,finalized_at),
  background_task_id)
WHERE finalized_at IS NOT NULL
  AND (substrate_run_json IS NOT NULL OR substrate_run_archive_sha256 IS NOT NULL
    OR routing_json IS NOT NULL OR routing_archive_sha256 IS NOT NULL
    OR initial_prompt_json IS NOT NULL OR initial_prompt_archive_sha256 IS NOT NULL
    OR prompt IS NOT NULL);
