use rusqlite::{params, OptionalExtension, Transaction};

use super::{fail_terminal_dispatch_tx, finish_item_attempts_tx};

pub(super) fn owner_cancellation(reason: Option<&str>, failed_attempts: i64) -> bool {
    reason.is_some_and(|reason| {
        reason.starts_with("owner_cancelled:") || reason.starts_with("blocked_by_cancelled:")
    }) || (reason.is_none() && failed_attempts == 0)
}

pub(super) fn cancelled_with_slice(
    tx: &Transaction<'_>,
    item_id: &str,
    campaign_id: &str,
    revision: i64,
    reason: Option<&str>,
    cancelled_at: i64,
    include_original_cascade: bool,
) -> rusqlite::Result<Vec<String>> {
    // Older cascades had no reason; their shared update time identifies the
    // items cancelled together without including independently cancelled ones.
    let mut statement = tx.prepare(
        "WITH RECURSIVE closure(id) AS (
           SELECT ?1 UNION
           SELECT d.to_id FROM work_item_deps d JOIN closure c ON d.from_id=c.id
             JOIN work_items wi ON wi.id=d.to_id
             WHERE d.type='blocks' AND wi.campaign_id=?2 AND wi.campaign_revision=?3
           UNION
           SELECT wi.id FROM work_items wi JOIN closure c ON wi.parent_id=c.id
             WHERE wi.campaign_id=?2 AND wi.campaign_revision=?3
         ) SELECT wi.id FROM work_items wi JOIN closure c ON c.id=wi.id
           WHERE wi.status='cancelled'
             AND (wi.id=?1 OR wi.cancellation_reason='blocked_by_cancelled:'||?1
               OR (?6 AND ((?4 IS NOT NULL AND wi.cancellation_reason=?4)
                 OR (?4 IS NULL AND wi.cancellation_reason IS NULL AND wi.updated_at=?5))))
           ORDER BY wi.id",
    )?;
    let ids = statement
        .query_map(
            params![
                item_id,
                campaign_id,
                revision,
                reason,
                cancelled_at,
                include_original_cascade
            ],
            |row| row.get(0),
        )?
        .collect();
    ids
}

pub(super) fn guard_direct_rearm(tx: &Transaction<'_>, item_id: &str) -> rusqlite::Result<()> {
    let blocker = tx
        .query_row(
            "SELECT b.id,b.title FROM work_item_deps d JOIN work_items b ON b.id=d.from_id
         WHERE d.to_id=?1 AND d.type='blocks' AND b.status='cancelled' ORDER BY b.id LIMIT 1",
            [item_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    if let Some(blocker) = blocker {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "rearm_slice_refused:cancelled_blocker:{}",
            serde_json::json!(blocker),
        )));
    }
    Ok(())
}

fn keep_blocked_cancelled(
    tx: &Transaction<'_>,
    ids: &mut Vec<String>,
    root: &str,
    verifier: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    if ids.len() <= 1 {
        return Ok(());
    }
    // The prospective restores count as unblocked by each other unless an
    // independent cancellation reaches them. Carry that cancellation down
    // the pending chain, including its verifiers.
    let mut statement = tx.prepare_cached(
        "WITH RECURSIVE candidates(id) AS (SELECT value FROM json_each(?1)),
         links(from_id,to_id) AS (
           SELECT d.from_id,d.to_id FROM candidates c JOIN work_item_deps d ON d.to_id=c.id
             WHERE d.type='blocks'
           UNION ALL
           SELECT w.parent_id,w.id FROM candidates c JOIN work_items w ON w.id=c.id
             WHERE w.parent_id IS NOT NULL
         ), held(id,reason) AS (
           SELECT l.to_id, CASE
             WHEN b.cancellation_reason GLOB 'owner_cancelled:*'
               OR b.cancellation_reason GLOB 'blocked_by_cancelled:*' THEN b.cancellation_reason
             ELSE 'blocked_by_cancelled:'||b.id END
           FROM links l JOIN work_items b ON b.id=l.from_id
           WHERE b.status='cancelled' AND b.id<>?2 AND b.id IS NOT ?3
             AND b.id NOT IN (SELECT id FROM candidates)
             AND l.to_id<>?2 AND l.to_id IS NOT ?3
           UNION
           SELECT l.to_id,h.reason FROM held h JOIN links l ON l.from_id=h.id
             WHERE l.to_id<>?2 AND l.to_id IS NOT ?3
         ) SELECT id,MIN(reason) FROM held GROUP BY id ORDER BY id",
    )?;
    let held = statement
        .query_map(
            params![serde_json::json!(ids).to_string(), root, verifier],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, reason) in &held {
        tx.execute(
            "UPDATE work_items SET cancellation_reason=?2,updated_at=?3,state_version=state_version+1
             WHERE id=?1 AND cancellation_reason IS NOT ?2",
            params![id, reason, now],
        )?;
    }
    ids.retain(|id| {
        held.binary_search_by(|(held_id, _)| held_id.cmp(id))
            .is_err()
    });
    Ok(())
}

// Match only idle descendants of an owner cancellation. A launch reservation,
// captured result, or unfinalized execution still belongs to the owner.
pub(super) const STRANDED_PENDING: &str = "work_items w
    JOIN work_item_deps d ON d.to_id=w.id AND d.type='blocks'
    JOIN work_items b ON b.id=d.from_id
    JOIN work_items owner ON owner.id=CASE WHEN b.cancellation_reason GLOB 'blocked_by_cancelled:*'
      THEN substr(b.cancellation_reason,length('blocked_by_cancelled:')+1) ELSE b.id END
    WHERE w.parent_id=epic.id AND w.campaign_id=epic.campaign_id
      AND w.campaign_revision=epic.campaign_revision
      AND w.status IN ('open','blocked') AND w.claimed_by IS NULL
      AND w.delivery_execution_id IS NULL AND b.status='cancelled'
      AND b.campaign_id=w.campaign_id AND b.campaign_revision=w.campaign_revision
      AND owner.status='cancelled'
      AND (owner.cancellation_reason GLOB 'owner_cancelled:*' OR (owner.cancellation_reason IS NULL
        AND NOT EXISTS (SELECT 1 FROM work_epic_failure f WHERE f.item_id=owner.id)
        AND NOT EXISTS (SELECT 1 FROM work_dispatch_intent i
          LEFT JOIN manager_task t ON t.background_task_id=i.bg_task_id
          WHERE i.item_id=owner.id AND i.superseded_at IS NULL
            AND (i.state<>'settled' OR COALESCE(t.task_state,t.status_snapshot) IN ('error','interrupt','cancelled')))))
      AND NOT EXISTS (SELECT 1 FROM work_dispatch_intent i WHERE i.item_id=w.id
        AND i.superseded_at IS NULL AND i.state IN ('pending','launched'))
      AND NOT EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=w.id
        AND x.adoption_state IS NULL AND x.terminal_state IS NULL)
      AND NOT EXISTS (SELECT 1 FROM work_settlement_saga s,json_each(s.affected_items_json) a
        WHERE s.outcome='settling' AND a.value=w.id)";

pub(super) fn cancel_stranded_pending(
    tx: &Transaction<'_>,
    campaign_id: &str,
    revision: i64,
    now: i64,
) -> rusqlite::Result<()> {
    let active = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM consult c JOIN campaign p ON p.campaign_id=c.consult_id
         WHERE c.consult_id=?1 AND p.spec_rounds_used=?2 AND c.consult_kind='spec'
           AND c.phase IN ('dispatch','close') AND c.phase=p.phase)",
        params![campaign_id, revision],
        |row| row.get::<_, bool>(0),
    )?;
    if !active {
        return Ok(());
    }
    let mut statement = tx.prepare_cached(&format!(
        "SELECT w.id,MIN(COALESCE(b.cancellation_reason,'blocked_by_cancelled:'||b.id))
         FROM work_graph_mint m JOIN work_items epic ON epic.id=m.epic_id
         CROSS JOIN {STRANDED_PENDING}
           AND m.campaign_id=?1 AND m.revision=?2 AND epic.status NOT IN ('done','cancelled')
         GROUP BY w.id",
    ))?;
    loop {
        let held = statement
            .query_map(params![campaign_id, revision], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if held.is_empty() {
            return Ok(());
        }
        for (id, reason) in held {
            tx.execute(
                "UPDATE work_items SET status='cancelled',state_version=state_version+1,updated_at=?2,
                    cancellation_reason=?3 WHERE id=?1",
                params![id, now, reason],
            )?;
            fail_terminal_dispatch_tx(tx, &id)?;
            finish_item_attempts_tx(tx, &id, now)?;
        }
    }
}

pub(super) fn rearm_cancellation_cascade(
    tx: &Transaction<'_>,
    item_id: &str,
    campaign_id: &str,
    revision: i64,
    role: Option<&str>,
    cancellation: Option<(Option<&str>, i64, bool)>,
    now: i64,
) -> rusqlite::Result<(Vec<String>, i64, bool)> {
    guard_direct_rearm(tx, item_id)?;
    let mut ids = if let Some((reason, cancelled_at, owner_cancelled)) = cancellation {
        cancelled_with_slice(
            tx,
            item_id,
            campaign_id,
            revision,
            reason,
            cancelled_at,
            owner_cancelled,
        )?
    } else {
        vec![item_id.to_owned()]
    };
    keep_blocked_cancelled(tx, &mut ids, item_id, None, now)?;
    let (attempts, cleared) = restore_cancelled_items(tx, &ids, revision, now)?;
    // An exhausted slice's paired verifier can have a different reason. It
    // still waits for the replacement delivery to be accepted and stamped.
    if let Some(role) = role {
        tx.execute(
            "UPDATE work_items
             SET status='blocked',claimed_by=NULL,claimed_at=NULL,completed_at=NULL,
                 cancellation_reason=NULL,state_version=state_version+1,updated_at=?3
             WHERE campaign_id=?1 AND campaign_revision=?4 AND campaign_role=?2
               AND status='cancelled'",
            params![campaign_id, format!("{role}v"), now, revision],
        )?;
    }
    Ok((ids, attempts, cleared))
}

pub(super) fn restore_cancelled_items(
    tx: &Transaction<'_>,
    ids: &[String],
    revision: i64,
    restored_at: i64,
) -> rusqlite::Result<(i64, bool)> {
    let mut attempts_superseded = 0;
    let mut epic_failure_cleared = false;
    for id in ids {
        // A live settled intent looks like a delivery awaiting review, even
        // after rejection. Supersede every live intent so a new worker can start.
        attempts_superseded += tx.execute(
            "UPDATE work_dispatch_intent SET superseded_at=?3
             WHERE item_id=?1 AND campaign_revision=?2 AND superseded_at IS NULL",
            params![id, revision, restored_at],
        )? as i64;
        epic_failure_cleared |= tx.execute(
            "DELETE FROM work_epic_failure WHERE item_id=?1 AND campaign_revision=?2",
            params![id, revision],
        )? > 0;
        tx.execute(
            "UPDATE work_items
             SET status=CASE WHEN requires_merged_ref=1 THEN 'blocked' ELSE 'open' END,
                 claimed_by=NULL,claimed_at=NULL,completed_at=NULL,cancellation_reason=NULL,
                 rearm_at=?2,state_version=state_version+1,updated_at=?2
             WHERE id=?1 AND status IN ('cancelled','open','in_progress','blocked')",
            params![id, restored_at],
        )?;
    }
    Ok((attempts_superseded, epic_failure_cleared))
}

pub(super) fn retain_recoverable_downstream_slices(
    tx: &Transaction<'_>,
    slices: &mut Vec<String>,
    item_id: &str,
    campaign_id: &str,
    reason: &str,
    cancelled_at: i64,
) -> rusqlite::Result<()> {
    if slices.is_empty() {
        return Ok(());
    }
    // Cancel still walks past an already terminal root. Do not promise that
    // re-arming it will restore slices that were stopped by a later call.
    let revision: Option<i64> = tx.query_row(
        "SELECT campaign_revision FROM work_items WHERE id=?1 AND status='cancelled' AND cancellation_reason=?2",
        params![item_id, reason],
        |row| row.get::<_, Option<i64>>(0),
    ).optional()?.flatten();
    if let Some(revision) = revision {
        let recoverable = cancelled_with_slice(
            tx,
            item_id,
            campaign_id,
            revision,
            Some(reason),
            cancelled_at,
            true,
        )?;
        slices.retain(|id| recoverable.binary_search(id).is_ok());
    } else {
        slices.clear();
    }
    Ok(())
}

pub(super) fn restore_outside_settlement_cascade(
    tx: &Transaction<'_>,
    item_id: &str,
    stamp_item_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let root = tx.query_row(
        "SELECT campaign_id,campaign_revision,cancellation_reason,updated_at,
           (SELECT COUNT(*) FROM work_dispatch_intent d WHERE d.item_id=wi.id
              AND d.campaign_revision=wi.campaign_revision AND d.state='failed' AND d.superseded_at IS NULL)
         FROM work_items wi WHERE id=?1 AND status='cancelled'
           AND campaign_id IS NOT NULL AND campaign_revision IS NOT NULL",
        [item_id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, i64>(3)?, row.get::<_, i64>(4)?)),
    ).optional()?;
    let Some((campaign_id, revision, reason, cancelled_at, failed_attempts)) = root else {
        return Ok(Vec::new());
    };
    let mut ids = cancelled_with_slice(
        tx,
        item_id,
        &campaign_id,
        revision,
        reason.as_deref(),
        cancelled_at,
        owner_cancellation(reason.as_deref(), failed_attempts),
    )?;
    keep_blocked_cancelled(tx, &mut ids, item_id, stamp_item_id, now)?;
    // The settlement marks the slice done and stamps its own verifier; only
    // other members of the cancellation need to return to their pending state.
    ids.retain(|id| id != item_id && Some(id.as_str()) != stamp_item_id);
    restore_cancelled_items(tx, &ids, revision, now)?;
    Ok(ids)
}
