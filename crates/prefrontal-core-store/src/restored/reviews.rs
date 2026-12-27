use rusqlite::{params, Transaction};

use super::{CutOffKind, CutOffWork, PutToRest, Restored, REASON};

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    let now = restored.now;
    let cut = tx.prepare(
        "SELECT coalesce(o.agent_id,p.agent_id),c.consult_id,
                coalesce(CASE WHEN json_valid(c.prompt_json) THEN c.prompt_json ->> '$.title' END,
                         CASE WHEN json_valid(c.prompt_json) THEN c.prompt_json ->> '$.prompt' END,c.consult_id),
                c.updated_at,c.consult_kind
         FROM consult c INDEXED BY ownership_live_consults
         LEFT JOIN work_owner o ON o.kind='consult' AND o.id=c.consult_id
         LEFT JOIN work_owner p ON p.kind='consult' AND p.id=c.parent_consult_id
         WHERE c.phase NOT IN ('done','failed','superseded')",
    )?.query_map([], |row| {
        let kind: String = row.get(4)?;
        CutOffWork::read(if kind == "verdict" { CutOffKind::Review } else { CutOffKind::Plan }, row)
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    let ids =
        serde_json::json!(cut.iter().map(|row| row.id.as_str()).collect::<Vec<_>>()).to_string();
    queue_seat_releases(tx, now)?;
    let attempts = tx.execute(
        "UPDATE llm_attempt SET state='canceled',cancel_requested_at=coalesce(cancel_requested_at,?1),
             settled_at=?1,next_action_at=?1,cancel_grace_at=NULL,
             error_json=CASE WHEN error_json IS NULL THEN json_object('code',?2)
                 ELSE json_object('code',?2,'cause',json(CASE WHEN json_valid(error_json) THEN error_json ELSE json_quote(error_json) END)) END
         WHERE state IN ('prepared','sent','canceling')",
        params![now, REASON],
    )?;
    // A dead seat whose result was never found can still be due for a probe.
    // Keep its original error and close just that pending recovery.
    tx.execute(
        "UPDATE llm_attempt SET late_recovery_status=?1, late_recovery_retry_at=NULL
         WHERE consult_kind='verdict' AND phase='fanout' AND subject_key GLOB 'slot[0-9]*:*'
           AND state='dead' AND error_json LIKE '%member_outcome_unknown%'
           AND (late_recovery_status IS NULL OR late_recovery_status='probing')
           AND EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=llm_attempt.consult_id
                       AND (c.updated_at>=?2 OR c.phase NOT IN ('done','failed','superseded')))",
        params![
            REASON,
            now.saturating_sub(crate::AlfonsoCoreStore::LATE_VERDICT_RECOVERY_WINDOW_MS)
        ],
    )?;
    // Keep what seats wrote, but do not append staging from a stopped attempt
    // into the panel's live evidence after the restore.
    tx.execute(
        "UPDATE evidence_staging SET retired_at=?1 WHERE retired_at IS NULL AND attempt_id IN (
           SELECT attempt_id FROM llm_attempt WHERE state='canceled' AND settled_at=?1 AND error_json ->> '$.code'=?2)",
        params![now, REASON],
    )?;
    tx.execute(
        "UPDATE request_execution SET state='failed',error_json=json_object('code',?2),settled_at=?1
         WHERE consult_id IN (SELECT value FROM json_each(?3)) AND state='pending'",
        params![now, REASON, ids],
    )?;
    tx.execute(
        "UPDATE campaign_fanout_send SET settled_at=?1 WHERE campaign_id IN (SELECT value FROM json_each(?2)) AND settled_at IS NULL",
        params![now, ids],
    )?;
    tx.execute(
        "UPDATE consult_pause_attempt SET stop_state='retracted' WHERE stop_state IN ('held','stopping')
         AND pause_id IN (SELECT pause_id FROM consult_pause WHERE resumed_at IS NULL)",
        [],
    )?;
    tx.execute(
        "UPDATE consult SET phase='failed',round=-1,phase_epoch=phase_epoch+1,terminal_reason=?2,
             routing_wait_json=NULL,routing_retry_at=NULL,updated_at=?1
         WHERE consult_id IN (SELECT value FROM json_each(?3))",
        params![now, REASON, ids],
    )?;
    tx.execute(
        "UPDATE campaign SET phase='failed',round_cursor=-1,phase_epoch=phase_epoch+1,terminal_outcome=?2,
             holding_reason=NULL,cancel_requested_at=coalesce(cancel_requested_at,?1),
             lease_owner_id=NULL,lease_expires_at=NULL,updated_at=?1
         WHERE campaign_id IN (SELECT value FROM json_each(?3)) AND phase NOT IN ('done','failed','superseded')",
        params![now, REASON, ids],
    )?;
    tx.execute(
        "UPDATE ask_requests SET canceled_at=?1,resolution_at=max(?1,coalesce(answered_at,0),coalesce(auto_proceeded_at,0)),resolution=?2
         WHERE asker_session_id IN (SELECT value FROM json_each(?3)) AND consumed_at IS NULL AND canceled_at IS NULL",
        params![now, REASON, ids],
    )?;
    for row in &cut {
        crate::consult_pause::close_terminal_consult_pauses_tx(tx, &row.id, now)?;
        crate::consult_usage::materialize_terminal_usage(tx, &row.id, "failed", REASON, now)?;
    }
    // Classifications, file-review rounds, panel/merge rounds, spec rounds,
    // and partition lineage stay readable. Recovery does not run them after
    // their parents have ended.
    let count = cut.len() + attempts;
    report.cut_off.extend(cut);
    Ok(count as u64)
}

fn queue_seat_releases(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    // Startup release discovery covers worker and sidekick owners, but not
    // consult attempts. Use the same checkout and placement as a seat send.
    tx.execute(
        "INSERT OR IGNORE INTO runner_session_release
           (project_root,session_id,reason,requested_at_ms,next_attempt_at_ms,runner,harness)
         SELECT root,session_id,'request_finished',?1,?1,runner,
                CASE WHEN runner='broca' THEN runner ELSE coalesce(harness,runner) END
         FROM (
           SELECT a.session_id, coalesce(nullif(trim(ctx ->> '$.repositoryReadCheckout'),''),
                    nullif(trim(ctx ->> '$.gatherRoot'),''),c.caller_directory) AS root,
                    coalesce(ctx ->> '$.workerPlacement.module','broca') AS runner,
                    ctx ->> '$.workerPlacement.harness' AS harness
           FROM (SELECT *, CASE WHEN json_valid(registry_context_json) THEN registry_context_json END AS ctx
                 FROM llm_attempt WHERE state IN ('prepared','sent','canceling')) a
           CROSS JOIN consult c USING(consult_id)
           WHERE (a.sent_at IS NOT NULL OR ctx ->> '$.brocaSend.sendId'=a.send_id)
             AND NOT EXISTS (SELECT 1 FROM runner_head_binding h WHERE h.native_session=a.session_id)
             AND NOT EXISTS (SELECT 1 FROM manager_task t WHERE t.session_id=a.session_id)
         ) WHERE root<>'' AND session_id<>''",
        [now],
    )?;
    Ok(())
}
