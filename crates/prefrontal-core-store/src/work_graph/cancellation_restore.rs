use rusqlite::{params, OptionalExtension, Transaction};

pub(super) fn owner_cancellation(reason: Option<&str>, failed_attempts: i64) -> bool {
    reason.is_some_and(|reason| reason.starts_with("owner_cancelled:"))
        || (reason.is_none() && failed_attempts == 0)
}

pub(super) fn cancelled_with_slice(
    tx: &Transaction<'_>,
    item_id: &str,
    campaign_id: &str,
    revision: i64,
    reason: Option<&str>,
    cancelled_at: i64,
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
             AND ((?4 IS NOT NULL AND wi.cancellation_reason=?4)
               OR (?4 IS NULL AND wi.cancellation_reason IS NULL AND wi.updated_at=?5))
           ORDER BY wi.id",
    )?;
    let ids = statement
        .query_map(
            params![item_id, campaign_id, revision, reason, cancelled_at],
            |row| row.get(0),
        )?
        .collect();
    ids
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
    if !owner_cancellation(reason.as_deref(), failed_attempts) {
        return Ok(Vec::new());
    }
    let mut ids = cancelled_with_slice(
        tx,
        item_id,
        &campaign_id,
        revision,
        reason.as_deref(),
        cancelled_at,
    )?;
    // The settlement marks the slice done and stamps its own verifier; only
    // other members of the cancellation need to return to their pending state.
    ids.retain(|id| id != item_id && Some(id.as_str()) != stamp_item_id);
    restore_cancelled_items(tx, &ids, revision, now)?;
    Ok(ids)
}
