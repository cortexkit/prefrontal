WITH RECURSIVE scope_ids AS (
  SELECT wi.id FROM work_items wi INDEXED BY work_list_item_origin_idx
  WHERE wi.origin_directory=?1 AND wi.campaign_id IS NULL
    AND NOT EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id)
  UNION
  SELECT x.work_item_id FROM work_item_executions x INDEXED BY work_list_execution_origin_idx
  JOIN work_items wi ON wi.id=x.work_item_id
  WHERE x.origin_directory=?1 AND x.adoption_state IS NULL AND wi.campaign_id IS NULL
  UNION
  SELECT wi.id FROM consult c INDEXED BY work_list_consult_directory_idx
    CROSS JOIN work_items wi INDEXED BY work_list_campaign_idx
    ON wi.campaign_id=c.consult_id WHERE c.caller_directory=?1
), item_rows AS (
  SELECT wi.rowid AS key, wi.id, wi.updated_at AS at, wi.type,
    COALESCE(t.task_state,t.status_snapshot,wi.status) AS execution_state,
    wi.status AS item_status, t.background_task_id AS execution_id, t.completed_at AS terminal_at,
    (x.terminal_state IS NULL AND t.finalized_at IS NULL) AS execution_unclosed,
    (SELECT saga.unscored FROM work_settlement_saga saga
      WHERE saga.item_id=wi.id AND saga.outcome='settled'
      ORDER BY saga.created_at DESC,saga.rowid DESC LIMIT 1) AS unscored,
    CASE WHEN json_valid(t.progress_json)
      THEN json_type(t.progress_json,'$.follow_up_failure.reason')='text' ELSE 0 END AS follow_up_failed,
    -- This probe runs per item; the ordered parent-history index scans answered asks.
    (SELECT a.request_id FROM ask_requests a INDEXED BY ask_requests_parent_pending_idx
      WHERE a.task_id=t.background_task_id AND a.recipient_kind='parent_session'
        AND a.parent_session_id=?2 AND a.answered_at IS NULL
        AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL
      ORDER BY a.asked_at DESC,a.request_id DESC LIMIT 1) AS ask_id,
    (x.terminal_state IS NULL AND t.finalized_at IS NULL AND t.background_task_id IS NOT NULL
      AND COALESCE(t.task_state,t.status_snapshot) NOT IN ('completed','error','cancelled','interrupt')) AS running,
    -- A campaign retry can be queued before the dispatcher links its execution.
    CASE WHEN wi.campaign_id IS NOT NULL AND wi.status='in_progress'
      AND (t.background_task_id IS NULL OR t.finalized_at IS NOT NULL OR x.terminal_state IS NOT NULL
        OR COALESCE(t.task_state,t.status_snapshot) IN ('completed','error','cancelled','interrupt'))
      THEN (SELECT q.bg_task_id FROM work_dispatch_intent q
        WHERE q.item_id=wi.id AND q.campaign_revision=wi.campaign_revision
          AND q.state='pending' AND q.superseded_at IS NULL
          AND (x.created_at IS NULL OR q.created_at>=x.created_at)
          AND NOT EXISTS (SELECT 1 FROM work_item_executions linked WHERE linked.background_task_id=q.bg_task_id)
        ORDER BY q.ordinal DESC LIMIT 1) END AS queued_id,
    EXISTS (SELECT 1 FROM work_item_executions ux
      JOIN manager_task ut ON ut.background_task_id=ux.background_task_id
      WHERE ux.work_item_id=wi.id AND ux.terminal_state IS NULL AND ux.adoption_state IS NULL
        AND wi.status NOT IN ('done','cancelled')
        AND ut.finalized_at IS NULL
        AND COALESCE(ut.task_state,ut.status_snapshot) IN ('completed','error','cancelled','interrupt')
        AND EXISTS (SELECT 1 FROM manager_task_result r
          WHERE r.background_task_id=ut.background_task_id
            AND r.snapshotted_at>=COALESCE(ut.started_at,ut.time_created))) AS delivered
  FROM scope_ids s JOIN work_items wi ON wi.id=s.id
  LEFT JOIN work_item_executions x ON x.id=(SELECT nx.id
    FROM work_item_executions nx INDEXED BY work_list_latest_execution_idx
    WHERE nx.work_item_id=wi.id AND nx.adoption_state IS NULL
    ORDER BY nx.created_at DESC,nx.id DESC LIMIT 1)
  LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
  WHERE (?3 IS NULL OR wi.campaign_id=?3)
    AND (?4 IS NULL OR (wi.status='blocked')=?4)
    AND (?5 IS NULL OR wi.updated_at>=?5)
    -- Explicit campaign, blocked, and recent-history filters retain matching closed items.
    AND (?3 IS NOT NULL OR ?4 IS NOT NULL OR ?5 IS NOT NULL OR wi.status IN ('open','in_progress','blocked'))
), candidates AS (
  SELECT key,id,at,type,COALESCE(queued_id,execution_id) AS execution_id,
    CASE WHEN queued_id IS NULL THEN ask_id END AS ask_id,
    CASE WHEN queued_id IS NOT NULL THEN 'pending'
      WHEN ask_id IS NOT NULL THEN 'answer_ask' WHEN follow_up_failed THEN 'follow_up_not_delivered'
      WHEN running THEN execution_state WHEN delivered THEN 'delivered'
      WHEN item_status='done' AND unscored THEN 'settled_unscored'
      ELSE CASE WHEN item_status IN ('done','cancelled') THEN item_status ELSE execution_state END END AS status,
    CASE WHEN queued_id IS NOT NULL OR running OR ask_id IS NOT NULL THEN 0
      WHEN delivered OR follow_up_failed THEN 1 ELSE 2 END AS priority,
    CASE WHEN queued_id IS NULL THEN terminal_at END AS terminal_at
  FROM item_rows WHERE (NOT ?6 OR delivered OR follow_up_failed)
    -- An item can still be in progress after its execution ends without a delivery.
    AND (?3 IS NOT NULL OR ?4 IS NOT NULL OR ?5 IS NOT NULL
      OR ask_id IS NOT NULL OR queued_id IS NOT NULL
      OR (execution_unclosed AND (execution_id IS NULL OR running OR follow_up_failed)) OR delivered)
  UNION ALL
  SELECT -a.rowid, a.request_id, a.asked_at, 'ask', NULL, a.request_id, 'answer_ask', 0, NULL
  FROM ask_requests a INDEXED BY ask_requests_parent_pending_idx
  WHERE NOT ?6 AND ?4 IS NULL AND ?5 IS NULL
    AND a.recipient_kind='parent_session' AND a.parent_session_id=?2
    AND a.answered_at IS NULL AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL
    AND (?3 IS NULL OR a.asker_session_id=?3 OR a.task_id=?3)
    AND NOT EXISTS (SELECT 1 FROM work_item_executions x WHERE x.background_task_id=a.task_id)
    AND (EXISTS (SELECT 1 FROM manager_task t WHERE t.background_task_id=a.task_id AND t.parent_directory=?1)
      OR EXISTS (SELECT 1 FROM consult c
        WHERE c.consult_id=COALESCE(a.task_id,a.asker_session_id) AND c.caller_directory=?1))
), remaining AS (
  SELECT * FROM candidates
  WHERE ?7 IS NULL OR priority>?7 OR (priority=?7 AND (at<?8 OR (at=?8 AND key<?9)))
)
