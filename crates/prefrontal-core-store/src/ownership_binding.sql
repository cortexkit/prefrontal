INSERT OR IGNORE INTO work_owner SELECT 'task',t.background_task_id,@AGENT@,t.time_created
  FROM manager_task t WHERE t.parent_session_id=@SESSION@ AND @AGENT@ IS NOT NULL
    AND NOT EXISTS(SELECT 1 FROM work_owner WHERE kind='task' AND id=t.background_task_id);
INSERT OR IGNORE INTO work_owner SELECT 'consult',c.consult_id,@AGENT@,c.created_at
  FROM consult c WHERE c.caller_session=@SESSION@ AND @AGENT@ IS NOT NULL
    AND NOT EXISTS(SELECT 1 FROM work_owner WHERE kind='consult' AND id=c.consult_id);
INSERT OR IGNORE INTO work_owner SELECT 'item',w.id,COALESCE(
  (SELECT o.agent_id FROM work_item_executions x LEFT JOIN work_owner o ON o.kind='task' AND o.id=x.background_task_id
    WHERE x.work_item_id=w.id ORDER BY x.created_at,x.id LIMIT 1),
  (SELECT agent_id FROM session_owner WHERE session=w.created_by LIMIT 1),
  (SELECT agent_id FROM work_owner WHERE kind='consult' AND id=w.campaign_id)),w.created_at
  FROM work_items w WHERE NOT EXISTS(SELECT 1 FROM work_owner WHERE kind='item' AND id=w.id)
    AND COALESCE(
      (SELECT o.agent_id FROM work_item_executions x LEFT JOIN work_owner o ON o.kind='task' AND o.id=x.background_task_id
        WHERE x.work_item_id=w.id ORDER BY x.created_at,x.id LIMIT 1),
      (SELECT agent_id FROM session_owner WHERE session=w.created_by LIMIT 1),
      (SELECT agent_id FROM work_owner WHERE kind='consult' AND id=w.campaign_id)) IS NOT NULL
    AND w.id IN (
      SELECT id FROM work_items WHERE created_by=@SESSION@
      UNION SELECT w.id FROM consult c JOIN work_items w ON w.campaign_id=c.consult_id WHERE c.caller_session=@SESSION@
    );
