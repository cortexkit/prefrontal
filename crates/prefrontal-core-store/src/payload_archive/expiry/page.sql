-- Tasks of folder ?1 that ended at or before ?2, after the key (?3, ?4).
SELECT COALESCE(completed_at,finalized_at),background_task_id
FROM manager_task INDEXED BY manager_task_text_expiry_idx
WHERE finalized_at IS NOT NULL
  AND (substrate_run_json IS NOT NULL OR substrate_run_archive_sha256 IS NOT NULL
    OR routing_json IS NOT NULL OR routing_archive_sha256 IS NOT NULL
    OR initial_prompt_json IS NOT NULL OR initial_prompt_archive_sha256 IS NOT NULL
    OR prompt IS NOT NULL)
  AND CASE WHEN json_valid(worktree_json) AND json_type(worktree_json,'$.repoRoot')='text' THEN json_extract(worktree_json,'$.repoRoot') ELSE COALESCE(parent_directory,'') END=?1
  AND COALESCE(completed_at,finalized_at)<=?2
  -- SQLite seeks to an expression only by a plain comparison, not by the pair.
  AND COALESCE(completed_at,finalized_at)>=?3
  AND (COALESCE(completed_at,finalized_at),background_task_id)>(?3,?4)
ORDER BY COALESCE(completed_at,finalized_at),background_task_id LIMIT +?5
