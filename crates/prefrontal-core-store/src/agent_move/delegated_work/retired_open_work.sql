WITH awaited_owners(kind, id) AS (
    SELECT 'head', scope_ref FROM session_scope INDEXED BY session_scope_agent_idx
    WHERE agent_id = ?1 AND kind = 'head'
    UNION ALL
    SELECT 'worker', id FROM work_owner INDEXED BY work_owner_agent
    WHERE agent_id = ?1 AND kind = 'task'
), parent_sessions(session) AS (
    SELECT DISTINCT session FROM session_owner WHERE agent_id = ?1
)
SELECT 'worker' AS kind, t.background_task_id AS id, t.background_task_id AS task_id,
       NULL AS module_id, NULL AS instance
FROM work_owner AS o INDEXED BY work_owner_agent
CROSS JOIN manager_task AS t ON t.background_task_id = o.id
LEFT JOIN manager_task_pause AS p ON p.background_task_id = t.background_task_id AND p.resumed_at IS NULL
LEFT JOIN work_item_executions AS x ON x.background_task_id = t.background_task_id AND x.adoption_state IS NULL
LEFT JOIN work_items AS w ON w.id = x.work_item_id
WHERE o.agent_id = ?1 AND o.kind = 'task' AND t.completed_at IS NULL AND t.finalized_at IS NULL
  AND COALESCE(t.task_state, t.status_snapshot) NOT IN ('completed','error','cancelled','interrupt')
  AND (p.background_task_id IS NOT NULL OR COALESCE(t.task_state, t.status_snapshot)
       IN ('pending','starting','running','completing','detached_pending','detached_running'))
  AND x.terminal_state IS NULL
  AND (w.id IS NULL OR w.status NOT IN ('done','cancelled','settled'))

UNION ALL

SELECT 'worker_question', a.request_id, a.task_id, NULL, NULL
FROM parent_sessions AS s
CROSS JOIN ask_requests AS a INDEXED BY ask_requests_parent_pending_idx ON a.parent_session_id = s.session
WHERE a.recipient_kind = 'parent_session' AND a.task_id IS NOT NULL
  AND a.answered_at IS NULL AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL
  AND a.consumed_at IS NULL

UNION ALL

SELECT 'delivery_review', w.id, t.background_task_id, NULL, NULL
FROM work_owner AS o INDEXED BY work_owner_agent
CROSS JOIN work_items AS w INDEXED BY ownership_live_items ON w.id = o.id
CROSS JOIN work_item_executions AS x ON x.id = (
    SELECT newest.id FROM work_item_executions AS newest
    WHERE newest.work_item_id = w.id AND newest.adoption_state IS NULL
    ORDER BY newest.created_at DESC, newest.id DESC LIMIT 1
)
CROSS JOIN manager_task AS t ON t.background_task_id = x.background_task_id
WHERE o.agent_id = ?1 AND o.kind = 'item' AND w.status NOT IN ('done','cancelled','settled')
  AND x.terminal_state IS NULL
  AND COALESCE(t.task_state, t.status_snapshot) IN ('completed','error','interrupt')
  AND NOT EXISTS (SELECT 1 FROM manager_task_evaluation AS e
                  WHERE e.background_task_id = t.background_task_id
                    AND (t.finalized_at IS NOT NULL OR e.outcome IN ('discarded','rejected')))
  -- Bind the delivery to this execution rather than to an earlier attempt.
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
       c.consult_id, NULL, NULL, NULL
FROM work_owner AS o INDEXED BY work_owner_agent
CROSS JOIN consult AS c ON c.consult_id = o.id
WHERE o.agent_id = ?1 AND o.kind = 'consult' AND c.phase NOT IN ('done','failed','superseded')
  AND c.parent_consult_id IS NULL

UNION ALL

SELECT CASE w.module_id WHEN 'prefrontal' THEN 'sidekick' ELSE 'module_work' END,
       w.work_key, NULL, w.module_id, COALESCE(i.instance, w.instance)
FROM awaited_owners AS o
CROSS JOIN awaited_work AS w INDEXED BY awaited_work_owner ON w.owner_kind = o.kind AND w.owner_id = o.id
LEFT JOIN awaited_work_instance AS i ON i.module_id = w.module_id
WHERE w.state = 'open'

UNION ALL

SELECT 'sidekick', s.request_id, NULL, NULL, NULL
FROM agent_sidekick_work AS s INDEXED BY agent_sidekick_owner_history
WHERE s.agent_id = ?1 AND s.ended_at_ms IS NULL
  AND s.status NOT IN ('answered','failed','lost','cancelled','timed_out')
  AND s.status IN ('pending','running','interrupted')
  AND NOT EXISTS (SELECT 1 FROM awaited_work AS w
                  WHERE w.module_id = 'prefrontal' AND w.work_key = s.request_id)
