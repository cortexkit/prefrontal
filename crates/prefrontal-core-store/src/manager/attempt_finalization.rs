use std::sync::LazyLock;
use std::time::Instant;

use rusqlite::{params, OptionalExtension, Transaction};

use crate::inbox::TargetTerminalCounts;
use crate::retention_writer_budget::{apply_prefix, WRITE_BUDGET};
use crate::{AlfonsoCoreStore, CoreStoreError};

const ENDED: &str =
    "COALESCE(t.task_state,t.status_snapshot) IN ('completed','error','cancelled','interrupt')";

pub(crate) fn is_ended(state: Option<&str>) -> bool {
    matches!(
        state,
        Some("completed" | "error" | "cancelled" | "interrupt")
    )
}

// Old campaign launches may only have a dispatch intent; include those as well
// as execution links, even if a newer attempt superseded them.
pub(crate) const NO_OPEN_ITEM: &str = "NOT EXISTS (SELECT 1 FROM work_item_executions x
    CROSS JOIN work_items w ON w.id=x.work_item_id
    WHERE x.background_task_id=t.background_task_id AND w.status NOT IN ('done','cancelled'))
    AND NOT EXISTS (SELECT 1 FROM work_dispatch_intent d
    CROSS JOIN work_items w ON w.id=d.item_id
    WHERE d.bg_task_id=t.background_task_id AND w.status NOT IN ('done','cancelled'))";

const HAS_ITEM: &str = "(EXISTS (SELECT 1 FROM work_item_executions x
    CROSS JOIN work_items w ON w.id=x.work_item_id
    WHERE x.background_task_id=t.background_task_id)
    OR EXISTS (SELECT 1 FROM work_dispatch_intent d
    CROSS JOIN work_items w ON w.id=d.item_id WHERE d.bg_task_id=t.background_task_id))";

const NOT_FENCED: &str = "NOT EXISTS (
    SELECT 1 FROM work_settlement_saga s INDEXED BY work_settlement_saga_settling_idx
    CROSS JOIN json_each(s.affected_items_json) a
    CROSS JOIN work_item_executions x ON x.work_item_id=a.value
    WHERE s.outcome='settling' AND x.background_task_id=t.background_task_id)";

const ITEM_ATTEMPTS: &str =
    "SELECT background_task_id FROM work_item_executions WHERE work_item_id=?1
    UNION SELECT bg_task_id FROM work_dispatch_intent WHERE item_id=?1";

static CLOSED_ATTEMPT: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT 1 FROM manager_task t WHERE t.background_task_id=?1 AND t.finalized_at IS NULL
             AND {ENDED} AND {HAS_ITEM} AND {NO_OPEN_ITEM} AND {NOT_FENCED}"
    )
});

/// A task shared by more than one item stays reviewable until the last closes.
pub(crate) fn finish_item_attempts_tx(
    tx: &Transaction<'_>,
    item: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let attempts = tx
        .prepare_cached(ITEM_ATTEMPTS)?
        .query_map([item], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for task in attempts {
        finish_closed_attempt_tx(tx, &task, now)?;
    }
    Ok(())
}

pub(crate) fn finish_closed_attempt_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> rusqlite::Result<Option<Option<TargetTerminalCounts>>> {
    if !tx.prepare_cached(&CLOSED_ATTEMPT)?.exists([task])? {
        return Ok(None);
    }
    // The cancel that stops this worker finds the task finished already, so it
    // no longer ends the dispatch itself.
    tx.prepare_cached(
        "UPDATE work_dispatch_intent
         SET state='failed',failure_reason='cancelled',settled_at=COALESCE(settled_at,?2),
             superseded_at=COALESCE(superseded_at,?2)
         WHERE bg_task_id=?1 AND state='launched'
           AND (SELECT status FROM work_items WHERE id=item_id)='cancelled'",
    )?
    .execute(params![task, now])?;
    mark_finalized_tx(tx, task, now, Some(now), now)
}

/// Backdating the latch must not reset the last-activity clock or forget an
/// earlier reclaim. The session sync pass lists bindings still open in
/// Entorhinal and queues their ends, so a stale session ID adds no work.
pub(super) fn mark_finalized_tx(
    tx: &Transaction<'_>,
    task: &str,
    finalized_at: i64,
    live_close: Option<i64>,
    now: i64,
) -> rusqlite::Result<Option<Option<TargetTerminalCounts>>> {
    let changed = tx.execute(
        "UPDATE manager_task SET finalized_at=?2,
           time_updated=COALESCE(?3,time_updated),
           worktree_reclaimed_at=CASE WHEN ?3 IS NULL THEN worktree_reclaimed_at END,
           progress_json=CASE WHEN json_valid(progress_json) AND json_type(progress_json,'$.slot_prompt')='object'
             THEN json_remove(progress_json,'$.slot_prompt','$.startupSteers') ELSE progress_json END
         WHERE background_task_id=?1 AND finalized_at IS NULL",
        params![task, finalized_at, live_close],
    )?;
    if changed == 0 {
        return Ok(None);
    }
    crate::session_scope::refresh_task_scope_tx(tx, task, now)?;
    let counts = super::run_close::settle_finished_task_tx(tx, task, now)?;
    if live_close.is_some() {
        crate::entorhinal_session_sync::queue_ended_session_end_tx(tx, task, now)?;
    }
    Ok(Some(counts))
}

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const PAGE_KEYS: usize = 128;
const PAGE_WRITES: usize = 32;

// Settle needs an item. Without one, a task still needs its run only if the
// prompt tool can follow up. Tasks with no stored substrate used OpenCode 1,
// which core can no longer prompt or read.
const OLD_ENOUGH_AND_UNNEEDED: &str = "t.finalized_at IS NULL AND
    ((t.substrate IS NULL AND t.time_updated<=?3)
      OR (t.substrate IS NOT NULL AND t.time_updated<=?2 AND (
        {HAS_ITEM} OR COALESCE(t.session_id,'')='' OR NOT (
          COALESCE(t.task_state,t.status_snapshot) IN ('completed','error')
          OR (COALESCE(t.task_state,t.status_snapshot)='cancelled' AND COALESCE(t.terminal_reason,'')='circuit_breaker')
          OR (COALESCE(t.task_state,t.status_snapshot)='interrupt' AND COALESCE(t.terminal_reason,'') IN ('host_interrupted','broca_interrupted'))
        ))))";

static OLD_ATTEMPT: LazyLock<String> = LazyLock::new(|| {
    let old = OLD_ENOUGH_AND_UNNEEDED.replace("{HAS_ITEM}", HAS_ITEM);
    format!("{old} AND {ENDED} AND {NO_OPEN_ITEM} AND {NOT_FENCED}")
});

pub(crate) static OLD_PAGE: LazyLock<String> = LazyLock::new(|| {
    // The index holds only unfinished tasks, a few dozen among tens of thousands.
    // Bound the keys before checking eligibility, even if every task is still needed.
    format!(
        "WITH keys AS MATERIALIZED (
               SELECT background_task_id FROM manager_task INDEXED BY manager_task_owned_stall_source_idx
               WHERE finalized_at IS NULL AND background_task_id>?1
               ORDER BY background_task_id LIMIT ?4
             ) SELECT t.background_task_id, CASE WHEN {} THEN 1 ELSE 0 END
             FROM keys CROSS JOIN manager_task t USING(background_task_id)
             ORDER BY t.background_task_id",
        *OLD_ATTEMPT
    )
});

static OLD_END_TIME: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT COALESCE(t.completed_at,t.time_updated) FROM manager_task t
             WHERE t.background_task_id=?1 AND {}",
        *OLD_ATTEMPT
    )
});

impl AlfonsoCoreStore {
    /// Visit one page without the writer, then recheck the selected tasks under
    /// the writer before finishing them. Resume after the last task considered.
    pub fn finish_old_attempts_page(
        &self,
        after: &str,
        now: i64,
    ) -> Result<(usize, Option<String>), CoreStoreError> {
        let day = now.saturating_sub(DAY_MS);
        let month = now.saturating_sub(30 * DAY_MS);
        let page = self.with_read(|conn| {
            conn.prepare_cached(&OLD_PAGE)?
                .query_map(params![after, day, month, PAGE_KEYS as i64], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let candidates = page.iter().filter(|(_, due)| *due).map(|(id, _)| id);
        let candidates = candidates.collect::<Vec<_>>();
        let next_page = || (page.len() == PAGE_KEYS).then(|| page[PAGE_KEYS - 1].0.clone());
        if candidates.is_empty() {
            return Ok((0, next_page()));
        }
        self.with_conn(|conn| {
            let deadline = Instant::now() + WRITE_BUDGET;
            let tx = crate::board_generations::transaction(conn)?;
            let (changed, consumed) = apply_prefix(
                &candidates[..candidates.len().min(PAGE_WRITES)],
                deadline,
                |task| {
                    let end: Option<i64> = tx
                        .prepare_cached(&OLD_END_TIME)?
                        .query_row(params![task, day, month], |row| row.get(0))
                        .optional()?;
                    match end {
                        Some(end) => mark_finalized_tx(&tx, task, end, None, now)
                            .map(|result| usize::from(result.is_some())),
                        None => Ok(0),
                    }
                },
            )?;
            tx.commit()?;
            let next = if consumed < candidates.len() {
                Some(candidates[consumed - 1].to_string())
            } else {
                next_page()
            };
            Ok((changed, next))
        })
    }
}

#[cfg(test)]
#[path = "attempt_finalization_tests.rs"]
mod tests;
