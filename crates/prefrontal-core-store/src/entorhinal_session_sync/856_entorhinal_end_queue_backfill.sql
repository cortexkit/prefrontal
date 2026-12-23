-- The Entorhinal end pass now reads only open `end` rows, and each write that
-- ends a bound runner session adds that row. Add the row once for every task
-- that ended before then and has none, so no ended session is left unqueued.
-- The predicates repeat SESSION_ENDED_PREDICATE and BROCA_SESSION_TASK in
-- entorhinal_session_sync.rs; the bound-task partial index keeps this to the
-- bound tasks instead of every task row.
INSERT INTO entorhinal_session_sync (background_task_id, op, updated_at)
SELECT task.background_task_id, 'end', COALESCE(task.finalized_at, task.time_updated, 0)
FROM manager_task task INDEXED BY manager_task_entorhinal_candidates_idx
WHERE task.substrate IN ('broca', 'thalamus-opencode')
  AND task.session_id IS NOT NULL AND task.session_id != ''
  AND (task.finalized_at IS NOT NULL
       OR (task.task_state = 'cancelled'
           AND COALESCE(task.terminal_reason, '') <> 'circuit_breaker'
           AND task.worktree_reclaimed_at IS NOT NULL))
ON CONFLICT(background_task_id, op) DO NOTHING;
