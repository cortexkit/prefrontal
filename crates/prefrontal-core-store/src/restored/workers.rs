use rusqlite::{params, Transaction};

use super::{AwaitingReview, CutOffKind, CutOffWork, PutToRest, Restored, REASON};

pub(crate) const LIVE_TASK: &str =
    "COALESCE(task_state,status_snapshot) NOT IN ('completed','error','cancelled','interrupt')";

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    let now = restored.now;
    // Drop the abandoned Git claim before changing the work items or tasks it protects.
    tx.execute(
        "UPDATE work_settlement_saga SET outcome='git_effect_incomplete',phase='git_effect_incomplete',
             idempotency_key='incomplete:' || operation_id,notes=?2,updated_at=?1 WHERE outcome='settling'",
        params![now, REASON],
    )?;
    let (review_work, deliveries) = awaiting_review(tx, report)?;

    // A worker terminalization can end its own awaits as session_ended. Mark
    // them lost first and suppress admission of their old progress or result.
    let awaited = tx.execute(
        "UPDATE awaited_work INDEXED BY awaited_work_module_open SET state='lost',ended_at_ms=?1,
             boot_owned=0,summary=?2,result_dropped_at_ms=?1,card_id=NULL,handed_progress_card_id=NULL,
             progress_text=NULL,handed_progress_seq=NULL,handed_progress_text=NULL
         WHERE state='open'",
        params![now, REASON],
    )?;
    let mut tasks = tx.prepare(&format!(
        "SELECT (SELECT agent_id FROM work_owner WHERE kind='task' AND id=t.background_task_id),
                t.background_task_id,coalesce(t.description,t.background_task_id),t.time_updated,
                CASE WHEN json_valid(worktree_json) THEN worktree_json ->> '$.branch' END,
                coalesce(CASE WHEN json_valid(worktree_json) THEN worktree_json ->> '$.tipSha' END,
                         CASE WHEN json_valid(progress_json) THEN progress_json ->> '$.cancellationObservation.commit_sha' END,
                         (SELECT d.head_sha FROM work_item_executions x
                          LEFT JOIN work_dispatch_intent i ON i.bg_task_id=x.background_task_id
                          JOIN delivery_snapshot d ON d.work_item_id=x.work_item_id AND d.execution_generation=coalesce(i.ordinal,1)
                          WHERE x.background_task_id=t.background_task_id AND x.adoption_state IS NULL AND d.built_at_ms>=x.created_at LIMIT 1))
         FROM manager_task t INDEXED BY ownership_live_tasks WHERE {LIVE_TASK}"
    ))?;
    let workers = tasks
        .query_map([], |row| {
            let mut work = CutOffWork::read(CutOffKind::Worker, row)?;
            work.branch = row.get(4)?;
            work.last_commit = row.get(5)?;
            Ok(work)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let task_ids = json_ids(workers.iter().map(|worker| worker.id.as_str()));
    let interrupted = tx.execute(
        &format!(
            "UPDATE manager_task INDEXED BY ownership_live_tasks
         SET task_state='interrupt',status_snapshot='interrupt',terminal_reason=?2,last_error=?2,
             recovery_state='terminal',resume_allowed=0,manual_resume_required=0,
             completed_at=coalesce(completed_at,?1),time_updated=?1,row_version=row_version+1
         WHERE {LIVE_TASK}"
        ),
        params![now, REASON],
    )?;
    report.cut_off.extend(workers);

    let items = tx.execute(
        "UPDATE work_items SET status='cancelled',state_version=state_version+1,
             cancellation_reason=?3,updated_at=?2,claimed_by=NULL,claimed_at=NULL
         WHERE status IN ('open','in_progress','blocked') AND id NOT IN (SELECT value FROM json_each(?1))
           AND (campaign_id IN (SELECT consult_id FROM consult INDEXED BY ownership_live_consults
                     WHERE phase NOT IN ('done','failed','superseded') AND consult_kind IN ('spec','campaign'))
                OR EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=work_items.id
                        AND x.terminal_state IS NULL AND x.adoption_state IS NULL
                        AND (work_items.status='in_progress' OR x.background_task_id IN (SELECT value FROM json_each(?4))))
                OR EXISTS (SELECT 1 FROM work_dispatch_intent i WHERE i.item_id=work_items.id
                         AND i.state IN ('pending','launched') AND i.superseded_at IS NULL))",
        params![review_work, now, REASON, task_ids],
    )?;
    tx.execute(
        "UPDATE work_item_executions INDEXED BY work_item_executions_reviewable_idx
         SET terminal_state='superseded_by_cancellation',terminalized_at=?1
         WHERE terminal_state IS NULL AND adoption_state IS NULL
           AND (background_task_id IN (SELECT value FROM json_each(?2))
                OR work_item_id IN (SELECT id FROM work_items WHERE status='cancelled' AND cancellation_reason=?3 AND updated_at=?1))",
        params![now, task_ids, REASON],
    )?;
    // Leave the execution's own delivery visible; the dispatch driver must
    // nevertheless stop looking for the result of its completed send.
    tx.execute(
        "UPDATE work_dispatch_intent SET
             state=CASE WHEN bg_task_id IN (SELECT value FROM json_each(?3)) THEN 'settled' ELSE 'failed' END,
             failure_reason=CASE WHEN bg_task_id NOT IN (SELECT value FROM json_each(?3)) THEN ?2 END,
             settled_at=?1 WHERE state IN ('pending','launched')",
        params![now, REASON, deliveries],
    )?;
    tx.execute(
        "UPDATE work_rearm_saga SET continue_from=NULL,continue_bg_task_id=NULL,continuation_drop_reason=?1
         WHERE (continue_from IS NOT NULL OR continue_bg_task_id IS NOT NULL)
           AND EXISTS (SELECT 1 FROM work_items WHERE id=item_id AND rearm_at=work_rearm_saga.rearm_at
                       AND status<>'done')",
        [REASON],
    )?;
    close_worker_controls(tx, now)?;
    Ok((interrupted + items + awaited) as u64)
}

fn json_ids<'a>(ids: impl Iterator<Item = &'a str>) -> String {
    serde_json::json!(ids.collect::<Vec<_>>()).to_string()
}

fn awaiting_review(
    tx: &Transaction<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<(String, String)> {
    let rows = tx.prepare(
        "SELECT wi.id, coalesce(o.agent_id,w.agent_id), t.background_task_id, wi.title,
                CASE WHEN json_valid(t.worktree_json) THEN t.worktree_json ->> '$.branch' END,
                coalesce(t.completed_at,t.time_updated)
         FROM work_items wi INDEXED BY work_items_status_idx
         CROSS JOIN work_item_executions x ON x.id=(SELECT id FROM work_item_executions
             WHERE work_item_id=wi.id AND adoption_state IS NULL AND terminal_state IS NULL
             ORDER BY created_at DESC,id DESC LIMIT 1)
         CROSS JOIN manager_task t ON t.background_task_id=x.background_task_id
         LEFT JOIN work_owner o ON o.kind='task' AND o.id=x.background_task_id
         LEFT JOIN work_owner w ON w.kind='item' AND w.id=wi.id
         LEFT JOIN work_dispatch_intent i ON i.bg_task_id=x.background_task_id
         WHERE wi.status IN ('open','in_progress','blocked') AND t.finalized_at IS NULL
           AND coalesce(t.task_state,t.status_snapshot) IN ('completed','error','cancelled','interrupt')
           AND (EXISTS (SELECT 1 FROM manager_task_result r WHERE r.background_task_id=x.background_task_id
                       AND r.snapshotted_at>=coalesce(t.started_at,t.time_created) AND r.result_text<>'')
                OR EXISTS (SELECT 1 FROM delivery_snapshot d WHERE d.work_item_id=wi.id
                           AND d.execution_generation=coalesce(i.ordinal,1)
                           AND d.built_at_ms>=max(x.created_at,coalesce(t.started_at,t.time_created))))
           AND NOT EXISTS (SELECT 1 FROM work_dispatch_intent next WHERE next.item_id=wi.id
                           AND next.state='pending' AND next.superseded_at IS NULL AND next.created_at>x.created_at)",
    )?.query_map([], |row| Ok((row.get::<_, String>(0)?, AwaitingReview {
        agent_id: row.get(1)?, id: row.get(2)?, title: row.get(3)?, branch: row.get(4)?, at_ms: row.get(5)?,
    })))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let items = json_ids(rows.iter().map(|(item, _)| item.as_str()));
    let tasks = json_ids(rows.iter().map(|(_, delivery)| delivery.id.as_str()));
    // There is no notes column on a pending delivery; its worker's progress
    // already keeps ancillary delivery facts. Keep the worker's submitted result intact.
    let marked = tx.prepare(
        "UPDATE manager_task SET progress_json=json_set(
             CASE WHEN json_valid(progress_json) THEN
                 CASE WHEN json_type(progress_json)='object' THEN progress_json ELSE '{}' END ELSE '{}' END,
             '$.restoreReviewNote',?2),row_version=row_version+1
         WHERE background_task_id IN (SELECT value FROM json_each(?1))
           AND CASE WHEN json_valid(progress_json) THEN progress_json ->> '$.restoreReviewNote' END IS NOT ?2
         RETURNING background_task_id",
    )?.query_map(params![tasks, REASON], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()?;
    report.awaiting_review.extend(
        rows.into_iter()
            .map(|(_, delivery)| delivery)
            .filter(|delivery| marked.contains(&delivery.id)),
    );
    Ok((items, tasks))
}

fn close_worker_controls(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    // Keep runner observations and journals. Ending the worker or sidekick
    // queues its live runs for the ordinary release worker.
    tx.execute_batch(
        "UPDATE codemode_run_scope SET lifecycle='terminal',end_settled=1
         WHERE lifecycle!='terminal' OR end_settled=0;
         DELETE FROM owned_execution_deadline;
         DELETE FROM owned_execution_stall;
         DELETE FROM owned_execution_pending_send;
         DELETE FROM owned_execution_tool_wait;
         DELETE FROM held_worker_ask_result WHERE (carrier,call_key) IN (
           SELECT carrier,call_key FROM held_worker_ask WHERE state IN ('held','published'));
         UPDATE held_worker_ask SET state='withdrawn' WHERE state IN ('held','published');",
    )?;
    // Record permission withdrawals without replaying them to the apps.
    tx.execute(
        "INSERT OR IGNORE INTO tool_permission_notice(elicitation_id,purpose,body_json,delivered,created_at,round)
         SELECT n.elicitation_id,'withdrawn',json_set(n.body_json,'$.purpose','withdrawn','$.reason',?2),1,?1,n.round
         FROM ask_requests a CROSS JOIN tool_permission_notice n ON n.elicitation_id=a.request_id
         WHERE a.task_id IS NOT NULL AND a.purpose='tool_permission' AND a.canceled_at IS NULL
           AND n.purpose IN ('head_ask','user_ask','escalated')
           AND NOT EXISTS (SELECT 1 FROM tool_permission_notice later WHERE later.elicitation_id=n.elicitation_id
                           AND (later.round>n.round OR later.round=n.round AND later.purpose IN ('settled','withdrawn')))",
        params![now, REASON],
    )?;
    tx.execute(
        "UPDATE tool_permission_notice SET delivered=1 WHERE delivered=0
           AND elicitation_id IN (SELECT request_id FROM ask_requests WHERE task_id IS NOT NULL AND purpose='tool_permission')",
        [],
    )?;
    tx.execute(
        "UPDATE ask_requests SET canceled_at=?1,resolution_at=?1,resolution=?2
         WHERE task_id IS NOT NULL AND (parent_session_id IS NOT NULL OR purpose='tool_permission')
           AND canceled_at IS NULL AND answered_at IS NULL AND auto_proceeded_at IS NULL",
        params![now, REASON],
    )?;
    tx.execute(
        "UPDATE worker_escape_request SET state='cancelled',resolution=?2,resolved_at_ms=?1 WHERE state='pending'",
        params![now, REASON],
    )?;
    Ok(())
}
