use super::{CutOffKind, PutToRest, Restored, MESSAGE, REASON};
use rusqlite::{params, Transaction};

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    let now = restored.now;
    let pending = format!(
        "h.state='pending' OR ({}) OR EXISTS (SELECT 1 FROM catalog_hire_deferred_start s
             WHERE s.request_key=h.request_key AND s.state IN ('notifying','waiting'))",
        crate::hire_request::CATALOG_HIRE_RECOVERY_PENDING,
    );
    let requests = report.collect(
        tx, CutOffKind::Hire,
        &format!("SELECT coalesce(h.supervisor_agent_id,s.proposer,d.proposer,h.agent_id),h.request_key,
                   coalesce(h.params_json ->> '$.name',s.package,h.request_key),h.updated_at_ms
            FROM hire_requests h LEFT JOIN catalog_hire_deferred_start s USING(request_key)
            LEFT JOIN hire_decisions d ON d.ask_id=substr(h.request_key,10) AND h.request_key GLOB 'hire-ask:*'
            WHERE {pending}"), [],
    )?;
    tx.execute(
        &format!("UPDATE hire_requests AS h SET state='failed',updated_at_ms=?1,
             claim_released_at_ms=CASE WHEN agent_id IS NULL THEN coalesce(claim_released_at_ms,?1) ELSE claim_released_at_ms END,
             reply_json=json_object('state','failed','code',?2,'detail',?3,'agent_id',agent_id,
                 'step',CASE last_completed_step WHEN 'a' THEN 'b' WHEN 'b' THEN 'c' WHEN 'c' THEN 'd'
                     WHEN 'd' THEN 'e' WHEN 'e' THEN 'f' WHEN 'f' THEN 'f' ELSE 'a' END)
             WHERE {pending}"), params![now, REASON, MESSAGE],
    )?;
    let decisions = report.collect(
        tx, CutOffKind::Hire,
        "SELECT d.proposer,d.ask_id,coalesce(d.action_json ->> '$.params.name',d.ask_id),coalesce(a.asked_at,d.next_at)
         FROM hire_decisions d LEFT JOIN ask_requests a ON a.request_id=d.ask_id
         WHERE d.outcome IS NULL AND NOT EXISTS (SELECT 1 FROM hire_requests h
             WHERE h.request_key=coalesce(d.edited_request_key,'hire-ask:'||d.ask_id)
               AND h.reply_json ->> '$.code'=?1 AND h.updated_at_ms=?2)", params![REASON, now],
    )?;
    // Keep approval receipts and write their normal closure without the
    // proposer notice or the cleanup that would follow an approved agent retirement.
    tx.execute(
        "UPDATE ask_requests SET canceled_at=CASE WHEN answered_at IS NULL THEN coalesce(canceled_at,?1) ELSE canceled_at END,
             resolution_at=?1,resolution=?2 WHERE purpose='hire_decision' AND resolution IS NULL
         AND request_id IN (SELECT ask_id FROM hire_decisions WHERE outcome IS NULL)",
        params![now, REASON],
    )?;
    tx.execute("UPDATE hire_decisions SET outcome=?1,last_code=?1,retire_cleanup_pending=0 WHERE outcome IS NULL", [REASON])?;
    tx.execute(
        "UPDATE catalog_hire_deferred_start SET state='failed',last_error=?1,last_error_detail=?2,
             failed_attempts=failed_attempts+1 WHERE state IN ('notifying','waiting')",
        params![REASON, MESSAGE],
    )?;
    finish_catalog_and_identity(tx, now)?;
    Ok(requests + decisions)
}

fn finish_catalog_and_identity(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    tx.execute_batch(
        "DELETE FROM catalog_hire_unfinished;
         DELETE FROM agent_catalog_hire_fence;
         DELETE FROM catalog_cutover_pending_local_hire;
         DELETE FROM catalog_hire_replacement WHERE replacement_ask_id IS NULL;
         DELETE FROM catalog_plan_reservation;
         DELETE FROM catalog_plan_pending;
         DELETE FROM catalog_use_freezing WHERE NOT EXISTS (
           SELECT 1 FROM agent_move_freeze f WHERE f.cut_id=catalog_use_freezing.cut_id);
         DELETE FROM catalog_use_request WHERE NOT EXISTS (
           SELECT 1 FROM catalog_detach_clear d WHERE d.request_key=catalog_use_request.request_key);
         DELETE FROM private_persona_release_intent;",
    )?;
    tx.execute(
        "UPDATE agent_identity_relay SET in_flight=0,outcome_kind='refusal',outcome_json=json_object('code',?2,'message',?3),
             updated_at_ms=?1 WHERE outcome_kind IS NULL OR outcome_kind IN ('transient','ambiguous')",
        params![now, REASON, MESSAGE],
    )?;
    tx.execute(
        "UPDATE agent_identity_create_continuation SET state='closed',completed_at_ms=?1,recovery_at_ms=NULL,
             refusal_json=json_object('code',?2) WHERE state='pending'",
        params![now, REASON],
    )?;
    tx.execute(
        "INSERT OR IGNORE INTO project_removal_expired_reviews(review_digest,project_id,expired_at_ms)
         SELECT review_digest,project_id,?1 FROM project_removal_reviews",
        [now],
    )?;
    tx.execute_batch("DELETE FROM project_removal_reviews;")?;
    Ok(())
}
