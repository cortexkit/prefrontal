-- The stranded-delivery sweep seeks unsettled tasks and recent completions.
-- Tasks that are not terminal in both state fields stay eligible at any cutoff.
-- Use the maximum timestamp for that group, the actual finalization time for
-- completed tasks, and omit the rest. No progress or heartbeat column is indexed.
CREATE INDEX manager_task_stranded_repair_source_idx ON manager_task (
    (CASE
       WHEN NOT (COALESCE(task_state,'') IN ('completed','error','cancelled','interrupt')
                 AND status_snapshot IN ('completed','error','cancelled','interrupt'))
         THEN 9223372036854775807
       WHEN task_state='completed' AND status_snapshot='completed' THEN finalized_at
     END),
    background_task_id
) WHERE (CASE
           WHEN NOT (COALESCE(task_state,'') IN ('completed','error','cancelled','interrupt')
                     AND status_snapshot IN ('completed','error','cancelled','interrupt'))
             THEN 9223372036854775807
           WHEN task_state='completed' AND status_snapshot='completed' THEN finalized_at
         END) IS NOT NULL;
