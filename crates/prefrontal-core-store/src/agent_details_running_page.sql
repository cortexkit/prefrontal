-- Running rows repeat the CASE arm of agent_details_running_counts.sql verbatim,
-- so a row listed here and a count from that file agree by construction.
SELECT * FROM work WHERE CASE
  -- Mason rows and background tasks run while their latest task holds a launch slot:
  -- starting (slot acquired, session being created), running (including a worker
  -- idle between turns or blocked on an ask) or completing. pending is a launch
  -- still queued for a slot; detached_pending and detached_running were parked by
  -- a crash or shutdown and wait for an explicit resume. A work item with no
  -- execution (an unminted campaign slice or verify leaf) has no task and never counts.
  WHEN source IN ('work_item','task') THEN status NOT IN ('done','cancelled','settled')
    AND NOT EXISTS (SELECT 1 FROM manager_task_pause p
      WHERE p.background_task_id=work.task_id AND p.resumed_at IS NULL)
    AND EXISTS (SELECT 1 FROM manager_task t WHERE t.background_task_id = work.task_id
      AND t.finalized_at IS NULL AND (t.task_state IN ('starting','running','completing')
        -- Older tasks have only a public status snapshot, which reports running.
        OR (t.task_state IS NULL AND t.status_snapshot = 'running')))
  -- Sidekick requests have no queued state: running means executing.
  WHEN source IN ('sidekick','sidekick_legacy') THEN status = 'running'
  -- Consults and V1 specs wait on their owner in approval (campaign plan approval),
  -- clarify (spec clarification ask), mint_pending (spec mint held for the owner)
  -- and awaiting_owner (a spec nothing can move without its owner).
  ELSE status NOT IN ('done','failed','superseded','approval','clarify','mint_pending','awaiting_owner','paused')
END
ORDER BY sort_at DESC,kind DESC,id DESC LIMIT ?5;
