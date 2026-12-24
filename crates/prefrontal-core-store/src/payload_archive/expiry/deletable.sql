-- Whether nothing can still need the texts of task ?1, whose chat is gone once
-- it has been quiet since ?2. ?3 keeps a row that was written a moment ago.
SELECT 1 FROM manager_task t
WHERE t.background_task_id=?1
  -- A task that isn't finalized can be resumed, retried or reviewed.
  AND t.finalized_at IS NOT NULL
  AND t.task_state IN ('completed','error','cancelled','interrupt')
  AND t.time_updated<=?3
  -- Rows of an item whose settlement is under way refuse every write.
  AND NOT EXISTS(SELECT 1 FROM work_settlement_saga s INDEXED BY work_settlement_saga_settling_idx
    CROSS JOIN json_each(s.affected_items_json) a
    CROSS JOIN work_item_executions x ON x.work_item_id=a.value
    WHERE s.outcome='settling' AND x.background_task_id=t.background_task_id)
  -- The runner counts from the chat's last activity: its sends and runs. The
  -- task's end usually is that; a run that was stopped later ends later.
  AND COALESCE(t.completed_at,t.finalized_at)<=?2
  AND COALESCE(t.started_at,0)<=?2
  AND NOT EXISTS(SELECT 1 FROM manager_task_run_heartbeat h
    WHERE h.background_task_id=t.background_task_id
      AND (h.last_active_status_at>?2 OR h.last_control_event_at>?2))
  AND NOT EXISTS(SELECT 1 FROM owned_execution_runner r
    WHERE r.session_id=t.session_id
      AND (r.ended_at_ms>?2
        OR (r.ended_at_ms IS NULL AND r.state IN ('active','paused','waiting'))))
  -- A message or a stop that hasn't settled can still start or read the run.
  AND NOT EXISTS(SELECT 1 FROM effect_intent e
    WHERE e.target_session=t.session_id
      AND e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run'))
  -- The checkout is kept until its review is over.
  AND (t.worktree_json IS NULL OR t.worktree_json=''
    OR t.worktree_reclaimed_at IS NOT NULL
    OR CASE WHEN json_valid(t.worktree_json)
         THEN json_type(t.worktree_json,'$.cleanupCompletedAt') END IS 'integer')
  -- A question of the worker that nobody answered.
  AND NOT EXISTS(SELECT 1 FROM ask_requests q
    WHERE q.task_id=t.background_task_id AND q.consumed_at IS NULL AND q.canceled_at IS NULL
      AND q.answered_at IS NULL AND q.auto_proceeded_at IS NULL)
  AND NOT EXISTS(SELECT 1 FROM ask_requests q
    WHERE q.asker_session_id=t.session_id AND q.canceled_at IS NULL
      AND q.answered_at IS NULL AND q.auto_proceeded_at IS NULL)
  -- An open item's retry takes over from its earlier tasks. A cancelled item of
  -- a running campaign can be started again.
  AND NOT EXISTS(SELECT 1 FROM work_item_executions x
    CROSS JOIN work_items w ON w.id=x.work_item_id
    LEFT JOIN campaign c ON c.campaign_id=w.campaign_id
    WHERE x.background_task_id=t.background_task_id
      AND (w.status NOT IN ('done','cancelled')
        OR c.phase NOT IN ('done','failed','superseded')))
