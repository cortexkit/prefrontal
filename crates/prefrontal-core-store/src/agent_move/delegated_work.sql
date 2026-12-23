WITH awaited_owners(kind, id) AS (
    SELECT 'head', scope_ref FROM session_scope
    WHERE agent_id = +?1 AND kind = 'head' AND (removed_at IS NULL OR ?3)
    UNION ALL
    SELECT 'worker', id FROM work_owner WHERE agent_id = +?1 AND kind = 'task'
), open_work(kind, id, title, state, opened_at, task_id, module_id, instance) AS (
    SELECT 'worker', t.background_task_id,
           COALESCE(NULLIF(w.title, ''), NULLIF(t.description, ''), t.background_task_id),
           CASE WHEN p.background_task_id IS NOT NULL THEN 'paused'
                ELSE COALESCE(t.task_state, t.status_snapshot) END,
           t.time_created, t.background_task_id, NULL, NULL
    FROM manager_task AS t INDEXED BY ownership_live_tasks
    CROSS JOIN work_owner AS o ON o.kind = 'task' AND o.id = t.background_task_id
    LEFT JOIN manager_task_pause AS p ON p.background_task_id = t.background_task_id
        AND p.resumed_at IS NULL
    LEFT JOIN work_item_executions AS x ON x.background_task_id = t.background_task_id
        AND x.adoption_state IS NULL
    LEFT JOIN work_items AS w ON w.id = x.work_item_id
    WHERE o.agent_id = +?1 AND t.completed_at IS NULL AND t.finalized_at IS NULL
      AND COALESCE(t.task_state, t.status_snapshot) NOT IN ('completed','error','cancelled','interrupt')
      AND (p.background_task_id IS NOT NULL OR COALESCE(t.task_state, t.status_snapshot)
           IN ('pending','starting','running','completing','detached_pending','detached_running'))
      AND x.terminal_state IS NULL
      AND (w.id IS NULL OR w.status NOT IN ('done','cancelled','settled'))

    UNION ALL

    SELECT 'worker_question', a.request_id, a.question, 'open', a.asked_at, a.task_id, NULL, NULL
    FROM ask_requests AS a INDEXED BY ask_requests_parent_pending_idx
    WHERE a.recipient_kind = 'parent_session' AND a.task_id IS NOT NULL
      AND a.answered_at IS NULL AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL
      AND a.consumed_at IS NULL
      AND EXISTS (SELECT 1 FROM session_owner AS s
                  WHERE s.session = a.parent_session_id AND s.agent_id = +?1)

    UNION ALL

    SELECT 'delivery_review', w.id, w.title, 'delivered_unsettled',
           COALESCE(t.completed_at, t.time_updated), t.background_task_id, NULL, NULL
    FROM work_items AS w INDEXED BY ownership_live_items
    CROSS JOIN work_owner AS o ON o.kind = 'item' AND o.id = w.id
    CROSS JOIN work_item_executions AS x ON x.id = (
        SELECT newest.id FROM work_item_executions AS newest
        WHERE newest.work_item_id = w.id AND newest.adoption_state IS NULL
        ORDER BY newest.created_at DESC, newest.id DESC LIMIT 1
    )
    CROSS JOIN manager_task AS t ON t.background_task_id = x.background_task_id
    WHERE o.agent_id = +?1 AND w.status NOT IN ('done','cancelled','settled')
      AND x.terminal_state IS NULL
      AND COALESCE(t.task_state, t.status_snapshot) IN ('completed','error','interrupt')
      AND NOT EXISTS (SELECT 1 FROM manager_task_evaluation AS e
                      WHERE e.background_task_id = t.background_task_id
                        AND (t.finalized_at IS NOT NULL OR e.outcome IN ('discarded','rejected')))
      -- A result or a captured snapshot must belong to this execution, not an earlier attempt.
      AND (instr(t.terminal_reason, 'completed_with_delivery') > 0
           OR EXISTS (SELECT 1 FROM manager_task_result AS r
                      WHERE r.background_task_id = t.background_task_id
                        AND r.snapshotted_at >= COALESCE(t.started_at, t.time_created))
           OR EXISTS (SELECT 1 FROM delivery_snapshot AS d
                      WHERE d.work_item_id = w.id AND d.built_at_ms >= x.created_at
                        AND d.built_at_ms >= COALESCE(t.started_at, t.time_created)
                        AND d.execution_generation = COALESCE((
                            SELECT i.ordinal FROM work_dispatch_intent AS i
                            WHERE i.item_id = w.id AND i.bg_task_id = t.background_task_id
                              AND i.superseded_at IS NULL
                            ORDER BY i.created_at DESC LIMIT 1
                        ), 1)))

    UNION ALL

    SELECT CASE c.consult_kind WHEN 'spec' THEN 'campaign' ELSE 'consult' END,
           c.consult_id,
           COALESCE(CASE WHEN json_valid(c.prompt_json)
                         THEN NULLIF(json_extract(c.prompt_json, '$.prompt'), '') END, c.consult_id),
           c.phase, c.created_at, NULL, NULL, NULL
    FROM consult AS c INDEXED BY ownership_live_consults
    CROSS JOIN work_owner AS o ON o.kind = 'consult' AND o.id = c.consult_id
    WHERE o.agent_id = +?1 AND c.phase NOT IN ('done','failed','superseded')
      AND c.parent_consult_id IS NULL

    UNION ALL

    -- Detached sidekick work uses the awaited-work state, even if its display row is stale.
    SELECT CASE w.module_id WHEN 'prefrontal' THEN 'sidekick' ELSE 'module_work' END,
           w.work_key, COALESCE(s.title, w.label),
           CASE w.module_id WHEN 'prefrontal' THEN 'running' ELSE w.state END,
           w.opened_at_ms, NULL, w.module_id, COALESCE(i.instance, w.instance)
    FROM awaited_owners AS o
    CROSS JOIN awaited_work AS w ON w.owner_kind = o.kind AND w.owner_id = o.id
    LEFT JOIN agent_sidekick_work AS s ON w.module_id = 'prefrontal' AND s.request_id = w.work_key
        AND s.agent_id = +?1
    LEFT JOIN awaited_work_instance AS i ON ?3 AND i.module_id = w.module_id
    WHERE w.state = 'open'

    UNION ALL

    SELECT 'sidekick', s.request_id, s.title, s.status, s.started_at_ms, NULL, NULL, NULL
    FROM agent_sidekick_work AS s INDEXED BY ownership_live_sidekicks
    WHERE s.agent_id = +?1 AND s.ended_at_ms IS NULL
      AND s.status NOT IN ('answered','failed','lost','cancelled','timed_out')
      AND s.status IN ('pending','running','interrupted')
      AND NOT EXISTS (SELECT 1 FROM awaited_work AS w
                      WHERE w.module_id = 'prefrontal' AND w.work_key = s.request_id)
)
SELECT kind, id, title, state, COUNT(*) OVER (), task_id, module_id, instance FROM open_work
ORDER BY opened_at DESC, kind, id DESC
LIMIT +?2
