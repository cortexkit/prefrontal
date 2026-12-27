, projection AS MATERIALIZED (
  SELECT p.*,
    COALESCE(t.task_state,t.status_snapshot) AS review_state,
    CASE WHEN selection.key IS NOT NULL THEN selection.value
      ELSE COALESCE(t.background_task_id,p.execution_id) END AS review_execution_id,
    CASE WHEN selection.key IS NOT NULL AND selection.value IS NULL
      THEN (SELECT wi.status FROM work_items wi WHERE wi.id=p.id) ELSE p.status END AS review_status,
    CASE WHEN p.status IN ('delivered','follow_up_not_delivered')
      THEN COALESCE(t.completed_at,t.time_updated,p.terminal_at) ELSE p.terminal_at END AS review_terminal_at,
    EXISTS (SELECT 1 FROM manager_task_result r WHERE r.background_task_id=t.background_task_id
      AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)) AS has_result,
    EXISTS (SELECT 1 FROM manager_task_result r WHERE r.background_task_id=t.background_task_id
      AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)
      AND instr(r.result_text,'<alfonso_background_result>')>0
      AND instr(r.result_text,'</alfonso_background_result>')>0) AS has_declaration,
    CASE WHEN COALESCE(t.task_state,t.status_snapshot) IN ('error','cancelled','interrupt')
      THEN COALESCE(NULLIF(t.terminal_reason,''),t.task_state,t.status_snapshot) END AS error_class,
    CASE WHEN json_valid(t.progress_json) THEN
      CASE WHEN json_type(t.progress_json,'$.follow_up_failure.reason')='text'
        THEN json_extract(t.progress_json,'$.follow_up_failure.reason') END END AS follow_up_failure,
    CASE WHEN json_valid(t.worktree_json) THEN CASE WHEN json_type(t.worktree_json,'$.repoRoot')='text'
      THEN json_extract(t.worktree_json,'$.repoRoot') END END AS repo_root,
    CASE WHEN json_valid(t.worktree_json) THEN CASE WHEN json_type(t.worktree_json,'$.path')='text'
      THEN json_extract(t.worktree_json,'$.path') END END AS worktree_path,
    CASE WHEN json_valid(t.worktree_json) THEN CASE WHEN json_type(t.worktree_json,'$.branch')='text'
      THEN json_extract(t.worktree_json,'$.branch') END END AS worktree_branch,
    CASE WHEN json_valid(t.worktree_json) THEN CASE WHEN json_type(t.worktree_json,'$.baseSha')='text'
      THEN json_extract(t.worktree_json,'$.baseSha') END END AS base_sha,
    CASE WHEN json_valid(t.worktree_json) THEN CASE WHEN json_type(t.worktree_json,'$.gitAdminId')='text'
      THEN json_extract(t.worktree_json,'$.gitAdminId') END END AS git_admin_id
  FROM page p LEFT JOIN selected_delivery selection ON selection.key=p.id
  LEFT JOIN manager_task t ON t.background_task_id=CASE
    WHEN selection.key IS NOT NULL THEN selection.value
     WHEN p.waiting OR p.status<>'follow_up_not_delivered' THEN p.execution_id ELSE COALESCE((
    SELECT u.background_task_id FROM work_item_executions x
    JOIN manager_task u ON u.background_task_id=x.background_task_id
    WHERE x.work_item_id=p.id
      AND x.terminal_state IS NULL AND x.adoption_state IS NULL AND u.finalized_at IS NULL
      AND COALESCE(u.task_state,u.status_snapshot) IN ('completed','error','cancelled','interrupt')
      AND (EXISTS (SELECT 1 FROM manager_task_result r WHERE r.background_task_id=u.background_task_id
        AND r.snapshotted_at>=COALESCE(u.started_at,u.time_created))
        OR CASE WHEN json_valid(u.progress_json)
          THEN json_type(u.progress_json,'$.follow_up_failure.reason')='text' ELSE 0 END)
    ORDER BY x.created_at DESC,x.id DESC LIMIT 1
  ),p.execution_id) END
), downstream(root_id,id,campaign_id) AS (
  SELECT p.id,wi.id,wi.campaign_id FROM page p JOIN work_items wi ON wi.id=p.id
  WHERE p.status='delivered' AND wi.campaign_id IS NOT NULL
    AND wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT LIKE '%v'
  UNION
  SELECT prior.root_id,d.to_id,prior.campaign_id FROM downstream prior
  JOIN work_item_deps d ON d.from_id=prior.id AND d.type='blocks'
  JOIN work_items wi ON wi.id=d.to_id AND wi.campaign_id=prior.campaign_id
), eligible AS MATERIALIZED (
  SELECT d.root_id,wi.id,wi.campaign_role AS alias
  FROM downstream d JOIN work_items wi ON wi.id=d.id
  WHERE wi.id<>d.root_id AND wi.status='open' AND wi.claimed_by IS NULL
    AND wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT LIKE '%v'
    AND EXISTS (SELECT 1 FROM work_item_deps pending JOIN work_items blocker ON blocker.id=pending.from_id
      WHERE pending.to_id=wi.id AND pending.type='blocks' AND blocker.status<>'done')
    AND NOT EXISTS (
      WITH RECURSIVE ancestors(id) AS (
        SELECT wi.parent_id UNION SELECT parent.parent_id FROM work_items parent JOIN ancestors a ON parent.id=a.id
      ) SELECT 1 FROM ancestors a JOIN work_items parent ON parent.id=a.id WHERE parent.status='cancelled'
    )
), blocked(root_id,id) AS (
  -- "Settling unblocks N" counts the slices that settling this delivered item
  -- would let start. Work-item writes keep the blocks graph acyclic. A slice that
  -- also waits on an unfinished item outside this set can't start from this
  -- settle, so the block is propagated to its dependents and none of them count.
  SELECT e.root_id,e.id FROM eligible e JOIN work_item_deps d ON d.to_id=e.id AND d.type='blocks'
  JOIN work_items b ON b.id=d.from_id
  WHERE b.status<>'done' AND b.id<>e.root_id
    AND NOT EXISTS (SELECT 1 FROM eligible other WHERE other.root_id=e.root_id AND other.id=b.id)
  UNION
  SELECT e.root_id,e.id FROM blocked b JOIN work_item_deps d ON d.from_id=b.id AND d.type='blocks'
  JOIN eligible e ON e.root_id=b.root_id AND e.id=d.to_id
), released AS MATERIALIZED (
  SELECT e.* FROM eligible e WHERE NOT EXISTS (
    SELECT 1 FROM blocked b WHERE b.root_id=e.root_id AND b.id=e.id
  )
)
SELECT p.id,p.review_status,p.type,p.review_execution_id,p.key,p.at,p.priority,
  CASE WHEN p.ask_id IS NOT NULL THEN
    (SELECT substr(question,1,110) FROM ask_requests WHERE request_id=p.ask_id)
    ELSE (SELECT substr(title,1,110) FROM work_items WHERE id=p.id) END AS title,
  CASE WHEN p.type='ask' THEN (SELECT CASE WHEN task_id GLOB 'ct_*' THEN task_id
    WHEN asker_session_id GLOB 'ct_*' THEN asker_session_id ELSE request_id END
    FROM ask_requests WHERE request_id=p.id)
    ELSE CASE WHEN p.ask_id IS NOT NULL THEN (SELECT CASE WHEN purpose='tool_permission'
      THEN request_id ELSE p.id END FROM ask_requests WHERE request_id=p.ask_id) END END AS prompt_id,
  p.ask_id,p.review_terminal_at,p.has_result,p.error_class,p.follow_up_failure,
  p.repo_root,p.worktree_path,p.worktree_branch,p.base_sha,
  (SELECT count(*) FROM released r WHERE r.root_id=p.id) AS unblocks,
  (SELECT json_group_array(alias) FROM (
    SELECT substr(alias,1,64) AS alias FROM released r WHERE r.root_id=p.id ORDER BY r.alias,r.id LIMIT 4
  )) AS unblocks_aliases,p.review_state,p.has_declaration,p.git_admin_id,
  (SELECT CASE WHEN json_valid(wi.run_defaults_json) AND json_type(wi.run_defaults_json,'$.base')='text'
    THEN json_extract(wi.run_defaults_json,'$.base') END FROM work_items wi WHERE wi.id=p.id) AS launch_base
FROM projection p ORDER BY p.priority,p.at DESC,p.key DESC
