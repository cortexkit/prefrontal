SELECT kind, count(*) FROM work
WHERE CASE
  -- Mason rows prefer a closed work item's status, otherwise the latest task's state.
  WHEN source = 'work_item' THEN status NOT IN ('done','cancelled','settled','completed','error','interrupt')
    -- Older tasks may have a terminal public snapshot but no canonical task state.
    AND NOT EXISTS (SELECT 1 FROM manager_task legacy
      WHERE legacy.background_task_id = work.task_id AND legacy.task_state IS NULL
        AND legacy.status_snapshot IN ('completed','error','cancelled','interrupt'))
  WHEN source = 'task' THEN status NOT IN ('completed','error','cancelled','interrupt')
  WHEN source IN ('sidekick','sidekick_legacy') THEN status NOT IN ('answered','failed','lost','cancelled','timed_out')
  ELSE status NOT IN ('done','failed','superseded')
END
GROUP BY kind;
