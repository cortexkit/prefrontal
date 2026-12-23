-- Looking up which agent owns a session walked every task the store ever had:
-- the forced index starts at the task, not at the session. The lookup runs in
-- the triggers of every new task, consult and work item, inside the write that
-- creates it, so minting one campaign held the writer for seconds. Without the
-- forced index a lookup by session seeks the session, and one by agent still
-- starts at the agent.
DROP VIEW session_owner;
CREATE VIEW session_owner(session,agent_id) AS
  SELECT json_extract(residence_address_json,'$.session'),agent_id FROM agent
  UNION ALL SELECT json_extract(residence_address_json,'$.lineage'),agent_id FROM agent
  UNION ALL SELECT bound_session,agent_id FROM session_scope WHERE agent_id IS NOT NULL
  UNION ALL SELECT t.session_id,o.agent_id FROM work_owner o
    JOIN manager_task t ON t.background_task_id=o.id
    WHERE o.kind='task';
-- Only that view named this index, and it doesn't use it any more.
DROP INDEX manager_task_owned_session_idx;
