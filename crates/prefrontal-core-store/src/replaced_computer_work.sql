INSERT OR IGNORE INTO replaced_computer_work
    (replacement_id,kind,work_id,sub_id,agent_id,display_id,title,outcome)
SELECT ?1,'worker',t.background_task_id,'',o.agent_id,
    COALESCE(w.id,t.background_task_id),COALESCE(w.title,t.description,t.background_task_id),NULL
FROM manager_task t
LEFT JOIN work_owner o ON o.kind='task' AND o.id=t.background_task_id
LEFT JOIN work_item_executions x ON x.background_task_id=t.background_task_id
LEFT JOIN work_items w ON w.id=x.work_item_id
WHERE COALESCE(t.task_state,t.status_snapshot) IN
    ('pending','starting','running','completing','detached_pending','detached_running')
UNION ALL
SELECT ?1,CASE c.consult_kind WHEN 'spec' THEN 'plan' ELSE 'review' END,c.consult_id,'',
    o.agent_id,c.consult_id,COALESCE(CASE WHEN json_valid(c.prompt_json) THEN
        COALESCE(json_extract(c.prompt_json,'$.title'),json_extract(c.prompt_json,'$.draft')) END,
        c.consult_id),CASE WHEN c.consult_kind='campaign' THEN c.phase END
FROM consult c LEFT JOIN work_owner o ON o.kind='consult' AND o.id=c.consult_id
WHERE c.parent_consult_id IS NULL
  AND c.phase NOT IN ('done','failed','superseded')
UNION ALL
SELECT ?1,'sidekick',s.request_id,'',s.agent_id,s.request_id,s.title,NULL
FROM agent_sidekick_work s
WHERE s.ended_at_ms IS NULL AND s.status IN ('pending','running','interrupted')
UNION ALL
SELECT ?1,'hire',h.request_key,'',COALESCE(h.supervisor_agent_id,h.agent_id),h.request_key,
    COALESCE(CASE WHEN json_valid(h.params_json) THEN json_extract(h.params_json,'$.name') END,
        h.request_key),NULL
FROM hire_requests h WHERE h.state='pending' OR EXISTS (
    SELECT 1 FROM catalog_hire_deferred_start s WHERE s.request_key=h.request_key
        AND s.state IN ('waiting','notifying'))
UNION ALL
SELECT ?1,'import',r.import_id,r.row_id,COALESCE(r.supervisor_agent_id,r.agent_id),r.row_id,r.project_id,NULL
FROM import_run_row r JOIN import_run i USING(import_id)
WHERE i.state='running' AND r.state IN ('waiting','pending','running')
UNION ALL
SELECT ?1,'program change',s.switch_id,'',s.agent_id,s.switch_id,s.target_harness,
    CASE WHEN s.origin<>'app' THEN s.state END
FROM runner_head_harness_switch s WHERE s.phase='open'
UNION ALL
SELECT ?1,'move',c.cut_id,'',c.agent_id,c.cut_id,COALESCE(a.name,c.agent_id),NULL
FROM agent_move_cut c LEFT JOIN agent a USING(agent_id)
WHERE EXISTS(SELECT 1 FROM agent_move_freeze f WHERE f.cut_id=c.cut_id)
UNION ALL
SELECT ?1,'move',f.cut_id,'',f.agent_id,f.cut_id,COALESCE(a.name,f.agent_id),NULL
FROM catalog_use_freezing f LEFT JOIN agent a USING(agent_id)
WHERE NOT EXISTS(SELECT 1 FROM agent_move_freeze preparing WHERE preparing.cut_id=f.cut_id)
UNION ALL
SELECT ?1,'move',i.cut_id,'',i.agent_id,i.cut_id,COALESCE(a.name,i.agent_id),i.phase
FROM agent_move_incoming i LEFT JOIN agent a USING(agent_id) WHERE i.phase<>'done'
UNION ALL
SELECT ?1,'move',t.cut_id,'',t.agent_id,t.cut_id,COALESCE(a.name,t.agent_id),'released'
FROM agent_move_tombstone t LEFT JOIN agent a USING(agent_id) WHERE t.archive_id IS NULL;
