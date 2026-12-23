WITH RECURSIVE subject AS (
    SELECT * FROM session_scope WHERE scope_ref = ?1
      AND (removed_at IS NULL OR removed_at >= ?2)
), lineage(scope_ref) AS (
    SELECT scope_ref FROM subject
    UNION
    SELECT s.parent_ref FROM lineage l JOIN session_scope s ON s.scope_ref = l.scope_ref
    WHERE s.parent_ref IS NOT NULL
)
SELECT s.kind, head.agent_id, head.name, s.removed_at IS NOT NULL,
       s.task_id, x.work_item_id, s.sidekick_session IS NOT NULL, b.request_id, sk.module_id,
       COALESCE(c.parent_consult_id, c.consult_id),
       COALESCE(p.consult_kind, c.consult_kind, CASE WHEN s.v2_session IS NOT NULL THEN 'spec' ELSE 'verdict' END),
       a.phase, a.subject_key
FROM subject s
LEFT JOIN work_item_executions x ON x.background_task_id = s.task_id AND x.adoption_state IS NULL
LEFT JOIN sidekick_session_binding b ON b.scope_ref = s.scope_ref
LEFT JOIN agent_sidekick_work sk ON sk.request_id = b.request_id
LEFT JOIN llm_attempt a ON a.attempt_id = (
    SELECT attempt_id FROM llm_attempt WHERE session_id = s.attempt_session
    ORDER BY created_at DESC, attempt_id DESC LIMIT 1
)
LEFT JOIN consult_follow_up_scope r ON r.session = s.consult_read_session
LEFT JOIN consult c ON c.consult_id = COALESCE(a.consult_id, r.consult_id)
LEFT JOIN consult p ON p.consult_id = c.parent_consult_id
LEFT JOIN work_owner t ON t.kind = 'task' AND t.id = s.task_id
LEFT JOIN agent head ON head.agent_id = COALESCE(
    (SELECT h.agent_id FROM lineage l JOIN session_scope h ON h.scope_ref = l.scope_ref
     WHERE h.kind = 'head'), t.agent_id, sk.agent_id
)
