use super::{dispatch_refused_before_admission, err, parse_status, row_to_dispatch_intent};
use crate::AlfonsoCoreStore;
use prefrontal_core::manager::provider_policy::PROVIDER_POLICY_REFUSAL;
use prefrontal_core::manager::SPEND_CONTINUATION_MODEL_UNAVAILABLE;
use prefrontal_core::work_graph::{
    store::WorkGraphStoreError,
    types::{dispatch_intent_id_for_rearm, WorkDispatchIntent, WorkItemStatus},
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};

pub(crate) const DISCARDED: &str = "delivery_discarded";

pub fn dispatch_delivery_discarded(reason: Option<&str>) -> bool {
    reason == Some(DISCARDED)
}

/// Whether only the owner may retry a refusal. Retrying automatically could repeat the
/// refused input or spend on another model when the original model cannot continue.
pub(super) fn input_was_refused(terminal_reason: Option<&str>) -> bool {
    matches!(
        terminal_reason,
        Some(
            "internal_doc_input_refused"
                | PROVIDER_POLICY_REFUSAL
                | SPEND_CONTINUATION_MODEL_UNAVAILABLE
        )
    )
}

pub fn dispatch_attempt_is_uncharged(reason: Option<&str>) -> bool {
    dispatch_delivery_discarded(reason) || dispatch_refused_before_admission(reason)
}

const SPEC_DISPATCH_SERIES: &str = "FROM work_dispatch_intent i
    JOIN work_items wi ON wi.id=i.item_id
    WHERE i.item_id=?1 AND i.campaign_revision=?2
      AND (i.superseded_at IS NULL OR (i.state='failed' AND i.failure_reason=?3))
    ORDER BY i.ordinal";

fn slice_rearm_at(conn: &Connection, item_id: &str) -> rusqlite::Result<Option<i64>> {
    Ok(conn
        .query_row(
            "SELECT rearm_at FROM work_items WHERE id=?1",
            [item_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten())
}

pub(crate) fn dispatch_budget_offsets_tx(
    tx: &Transaction<'_>,
    item_id: &str,
    revision: i64,
    before_ordinal: i64,
) -> rusqlite::Result<i64> {
    let refusals: i64 = tx.query_row(
        "SELECT COUNT(*) FROM work_dispatch_intent WHERE item_id=?1 AND campaign_revision=?2
           AND superseded_at IS NULL AND CASE WHEN json_valid(failure_reason)
             THEN json_extract(failure_reason,'$.kind') END='routing_launch_refused'
           AND EXISTS(SELECT 1 FROM manager_task task WHERE task.background_task_id=bg_task_id
             AND task.session_id IS NULL AND task.task_state='error'
             AND task.finalized_at IS NOT NULL
             AND NOT EXISTS(SELECT 1 FROM manager_task_result result WHERE result.background_task_id=task.background_task_id))",
        params![item_id, revision],
        |row| row.get(0),
    )?;
    let rearm_at = slice_rearm_at(tx, item_id)?;
    let mut statement = tx.prepare_cached(
        "SELECT intent_id,ordinal FROM work_dispatch_intent WHERE item_id=?1 AND campaign_revision=?2
           AND state='failed' AND failure_reason=?3 AND superseded_at IS NOT NULL AND ordinal<?4",
    )?;
    let mut rows = statement.query(params![item_id, revision, DISCARDED, before_ordinal])?;
    let mut offsets = refusals;
    while let Some(row) = rows.next()? {
        let intent: String = row.get(0)?;
        let ordinal = row.get(1)?;
        if intent == dispatch_intent_id_for_rearm(item_id, revision, ordinal, rearm_at) {
            offsets += 1;
        }
    }
    Ok(offsets)
}

impl AlfonsoCoreStore {
    /// Ordered attempts for composing a successor brief, including discarded
    /// ordinals that ordinary dispatch and execution reads must keep retired.
    pub fn list_spec_dispatch_series(
        &self,
        item_id: &str,
        revision: i64,
    ) -> Result<Vec<WorkDispatchIntent>, WorkGraphStoreError> {
        self.with_read(|conn| {
            let mut statement =
                conn.prepare_cached(&format!("SELECT i.*, wi.rearm_at {SPEC_DISPATCH_SERIES}"))?;
            let mut rows = statement.query(params![item_id, revision, DISCARDED])?;
            let mut attempts = Vec::new();
            while let Some(row) = rows.next()? {
                let intent = row_to_dispatch_intent(row)?;
                // Discard retires the launch, not its ordinal. Explicitly re-arming
                // the slice starts a new series whose first ordinal is one.
                if intent.superseded_at.is_none()
                    || discarded_slice_in_current_series(row, item_id)?
                {
                    attempts.push(intent);
                }
            }
            Ok(attempts)
        })
        .map_err(err)
    }

    /// Latest intent and uncharged ordinals in the active retry series of an open item.
    /// The launch path needs the frozen briefs; the eligibility check does not.
    pub fn spec_dispatch_retry_series(
        &self,
        item_id: &str,
        revision: i64,
    ) -> Result<Option<(String, i64)>, WorkGraphStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(&format!(
                "SELECT i.intent_id,i.campaign_revision,i.ordinal,i.failure_reason,
                        i.superseded_at,wi.rearm_at,wi.status {SPEC_DISPATCH_SERIES}"
            ))?;
            let mut rows = statement.query(params![item_id, revision, DISCARDED])?;
            let mut latest = None;
            let mut uncharged = 0;
            while let Some(row) = rows.next()? {
                if latest.is_none()
                    && matches!(
                        parse_status(&row.get::<_, String>("status")?)?,
                        WorkItemStatus::Done | WorkItemStatus::Cancelled
                    )
                {
                    return Ok(None);
                }
                if row.get::<_, Option<i64>>("superseded_at")?.is_none()
                    || discarded_slice_in_current_series(row, item_id)?
                {
                    latest = Some(row.get("intent_id")?);
                    let reason: Option<String> = row.get("failure_reason")?;
                    uncharged += i64::from(dispatch_attempt_is_uncharged(reason.as_deref()));
                }
            }
            Ok(latest.map(|id| (id, uncharged)))
        })
        .map_err(err)
    }

    /// Reopen slices left in progress by older versions at discard finalization.
    pub fn recover_discarded_spec_slices(
        &self,
        campaign_id: &str,
        now: i64,
    ) -> Result<Vec<String>, WorkGraphStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let reopened = reopen_discarded_spec_slices_tx(&tx, campaign_id, None, now)?;
            tx.commit()?;
            Ok(reopened)
        })
        .map_err(err)
    }
}

pub(crate) fn reopen_discarded_dispatch_tx(
    tx: &Transaction<'_>,
    task_id: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    let campaign: Option<String> = tx
        .query_row(
            "SELECT campaign_id FROM work_dispatch_intent WHERE bg_task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .optional()?;
    match campaign {
        Some(campaign) => {
            Ok(!reopen_discarded_spec_slices_tx(tx, &campaign, Some(task_id), now)?.is_empty())
        }
        None => Ok(false),
    }
}

// Match the failed dispatch intent written at finalization, even if the task
// evaluation has not been recorded yet. A newer intent or linked execution
// owns the slice instead, even while that execution is waiting for review.
pub(super) const DISCARDED_SPEC_SLICE_CANDIDATES_SQL: &str =
    "SELECT wi.id, wi.campaign_revision, wi.rearm_at, i.intent_id, i.ordinal
         FROM work_items wi
         JOIN work_dispatch_intent i ON i.item_id=wi.id AND i.campaign_revision=wi.campaign_revision
         JOIN manager_task task ON task.background_task_id=i.bg_task_id
         JOIN consult c ON c.consult_id=wi.campaign_id
         JOIN campaign p ON p.campaign_id=wi.campaign_id
         WHERE wi.campaign_id=?1 AND (?2 IS NULL OR i.bg_task_id=?2)
           AND c.consult_kind='spec' AND c.phase='dispatch' AND p.phase='dispatch'
           AND wi.campaign_revision=(SELECT MAX(campaign_revision) FROM work_items WHERE campaign_id=?1)
           AND wi.type='task' AND wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT GLOB '*v'
           AND wi.status='in_progress' AND task.finalized_at IS NOT NULL
           AND i.state='failed' AND i.failure_reason=?3 AND i.superseded_at IS NOT NULL
           AND NOT EXISTS(SELECT 1 FROM work_dispatch_intent other
               WHERE other.item_id=wi.id AND other.campaign_revision=wi.campaign_revision
                 AND other.superseded_at IS NULL
                 AND (other.ordinal>=i.ordinal OR other.state IN ('pending','launched')))
           AND COALESCE((SELECT e.background_task_id FROM work_item_executions e
               WHERE e.work_item_id=wi.id AND e.adoption_state IS NULL
                ORDER BY e.created_at DESC,e.id DESC LIMIT 1), i.bg_task_id)=i.bg_task_id";

pub(super) fn discarded_slice_in_current_series(
    row: &rusqlite::Row<'_>,
    item: &str,
) -> rusqlite::Result<bool> {
    let intent: String = row.get("intent_id")?;
    Ok(intent
        == dispatch_intent_id_for_rearm(
            item,
            row.get("campaign_revision")?,
            row.get("ordinal")?,
            row.get("rearm_at")?,
        ))
}

fn reopen_discarded_spec_slices_tx(
    tx: &Transaction<'_>,
    campaign_id: &str,
    task_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let mut statement = tx.prepare_cached(DISCARDED_SPEC_SLICE_CANDIDATES_SQL)?;
    let mut rows = statement.query(params![campaign_id, task_id, DISCARDED])?;
    let mut reopen = Vec::new();
    while let Some(row) = rows.next()? {
        let item: String = row.get(0)?;
        if discarded_slice_in_current_series(row, &item)? {
            reopen.push(item);
        }
    }
    for item in &reopen {
        tx.execute(
            "UPDATE work_items SET status='open',state_version=state_version+1,claimed_by=NULL,
                    claimed_at=NULL,completed_at=NULL,updated_at=?2 WHERE id=?1",
            params![item, now],
        )?;
    }
    Ok(reopen)
}
