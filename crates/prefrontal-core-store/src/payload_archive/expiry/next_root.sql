-- One seek per folder: the first one at or after ?1.
SELECT CASE WHEN json_valid(worktree_json) AND json_type(worktree_json,'$.repoRoot')='text' THEN json_extract(worktree_json,'$.repoRoot') ELSE COALESCE(parent_directory,'') END
FROM manager_task INDEXED BY manager_task_text_expiry_idx
WHERE finalized_at IS NOT NULL
  AND (substrate_run_json IS NOT NULL OR substrate_run_archive_sha256 IS NOT NULL
    OR routing_json IS NOT NULL OR routing_archive_sha256 IS NOT NULL
    OR initial_prompt_json IS NOT NULL OR initial_prompt_archive_sha256 IS NOT NULL
    OR prompt IS NOT NULL)
  AND CASE WHEN json_valid(worktree_json) AND json_type(worktree_json,'$.repoRoot')='text' THEN json_extract(worktree_json,'$.repoRoot') ELSE COALESCE(parent_directory,'') END>=?1
ORDER BY CASE WHEN json_valid(worktree_json) AND json_type(worktree_json,'$.repoRoot')='text' THEN json_extract(worktree_json,'$.repoRoot') ELSE COALESCE(parent_directory,'') END LIMIT 1
