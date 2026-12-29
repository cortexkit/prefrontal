WITH closed AS MATERIALIZED (
    SELECT a.request_id,a.purpose,a.head_agent_id,a.asker_agent_id,a.asker_session_id,
           a.task_id, EXISTS(SELECT 1 FROM review r WHERE r.ask_request_id=a.request_id) AS is_review
    FROM ask_requests a
    WHERE a.request_id IN (SELECT value FROM json_each(?1))
      AND a.recipient_kind='user' AND NOT ({open})
), owners AS (
    SELECT a.*,
           w.background_task_id AS worker_id,w.parent_session_id,
           COALESCE(w.task_state,w.status_snapshot) IN ('completed','error','cancelled','interrupt') AS ended,
           (SELECT parent_ref FROM session_scope s WHERE s.task_id=w.background_task_id AND s.kind='worker'
            ORDER BY removed_at IS NOT NULL,updated_at DESC LIMIT 1) AS parent_ref
    FROM closed a LEFT JOIN manager_task w ON w.background_task_id=COALESCE(
        (SELECT t.background_task_id FROM manager_task t WHERE t.background_task_id=a.task_id),
        (SELECT CASE WHEN count(*)=1 THEN min(t.background_task_id) END FROM manager_task t
         WHERE t.session_id IN (a.asker_session_id,
                  CASE WHEN substr(a.asker_session_id,1,8)='alfonso:' THEN substr(a.asker_session_id,9) END)))
)
SELECT request_id,purpose,is_review,
       CASE
           WHEN head_agent_id IS NOT NULL OR (worker_id IS NULL AND asker_agent_id IS NOT NULL) THEN
               (SELECT h.agent_id FROM agent h WHERE h.agent_id=COALESCE(a.head_agent_id,a.asker_agent_id)
                   AND terminal_reason IS NULL AND {head_role})
           WHEN worker_id IS NULL OR ended THEN
               (SELECT CASE WHEN count(*)=1 THEN min(h.agent_id) END FROM agent h
                WHERE terminal_reason IS NULL AND {head_role} AND (
                   (a.parent_ref IS NOT NULL AND h.agent_id IN
                       (SELECT s.agent_id FROM session_scope s WHERE s.kind='head' AND s.scope_ref=a.parent_ref))
                   OR (a.parent_ref IS NULL AND json_extract(h.residence_address_json,'$.session')=
                       CASE WHEN a.ended THEN a.parent_session_id ELSE a.asker_session_id END)))
       END AS head,
       CASE WHEN head_agent_id IS NULL AND NOT ended THEN worker_id END AS worker
FROM owners a
