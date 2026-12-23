use rusqlite::{params, Transaction, TransactionBehavior};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const DELIVERED_RETENTION_MS: i64 = 24 * 60 * 60 * 1000;
pub const ITEM_RETENTION_MS: i64 = 30 * DELIVERED_RETENTION_MS;
const WRITE_BATCH: usize = 32;

const PRUNABLE_ITEM: &str = "ended_at_ms <= ?1 AND handed_progress_seq IS NULL
    AND (state IN ('cancelled', 'session_ended') OR result_dropped_at_ms IS NOT NULL
      OR (delivered_at_ms IS NOT NULL AND (
        owner_kind = 'head' OR result_consumed_at_ms IS NOT NULL
        OR NOT EXISTS (SELECT 1 FROM manager_task t
            WHERE t.background_task_id = awaited_work.owner_id AND t.finalized_at IS NULL
              AND COALESCE(t.task_state, t.status_snapshot) <> 'cancelled')
      )))";
/// A row whose payload retention clears: its delivery (or, with no delivery to
/// wait for, its end) is at least a day old, and it still holds payload.
///
/// The `ended_at_ms <= ?1` term lets the search stop at the cutoff in the
/// payload index instead of walking the payloads of rows that ended within the
/// last day. Every writer stamps a delivery at or after the row's end, so the
/// term drops no row the delivery clock makes due. A delivery stamped before
/// the end (only possible if the clock went backwards) is cleared once the end
/// itself is a day old.
///
/// The last term must stay the same expression as the WHERE of
/// `awaited_work_payload_ended` (migration 755), or [`CLEAR_SOURCE`] can't use
/// that index and the candidate read fails to prepare.
const CLEARABLE_PAYLOAD: &str = "ended_at_ms <= ?1
    AND COALESCE(delivered_at_ms, CASE
        WHEN state IN ('cancelled', 'session_ended') OR result_dropped_at_ms IS NOT NULL
        THEN ended_at_ms END) <= ?1
    AND (summary IS NOT NULL OR more IS NOT NULL OR progress_text IS NOT NULL
      OR notice_record_writer IS NOT NULL OR notice_record_id IS NOT NULL
      OR progress_notice_record_writer IS NOT NULL OR progress_notice_record_id IS NOT NULL
      OR request_json IS NOT NULL OR caller_directory IS NOT NULL
      OR rest_not_kept <> 0 OR sidekick_show_more <> 0)";
/// Where the clear step looks for candidates: the partial index of rows that
/// still hold payload, read in end order up to the cutoff. Cleared rows keep
/// their pages, so walking every ended row read nearly the whole table on each
/// pass. Naming the index keeps the planner from taking `awaited_work_ended`,
/// the index of every ended row, which would bring that walk back.
const CLEAR_SOURCE: &str = "awaited_work INDEXED BY awaited_work_payload_ended";
const CLEAR_PAYLOAD: &str =
    "UPDATE awaited_work SET summary = NULL, more = NULL, progress_text = NULL,
    notice_record_writer = NULL, notice_record_id = NULL,
    progress_notice_record_writer = NULL, progress_notice_record_id = NULL,
    request_json = NULL, caller_directory = NULL, rest_not_kept = 0, sidekick_show_more = 0";

#[cfg(test)]
#[path = "retention_tests.rs"]
mod tests;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AwaitedWorkPrune {
    pub deleted: usize,
    pub cleared: usize,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct LandedWorkerResult {
    pub module: String,
    pub key: String,
    pub delivered_at: i64,
}

impl AlfonsoCoreStore {
    pub fn unconsumed_landed_worker_results(
        &self,
        task_id: &str,
    ) -> Result<Vec<LandedWorkerResult>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT module_id,work_key,delivered_at_ms FROM awaited_work
                 WHERE owner_kind='worker' AND owner_id=?1 AND state IN ('done','failed','lost')
                   AND delivered_at_ms IS NOT NULL AND result_consumed_at_ms IS NULL
                   AND result_dropped_at_ms IS NULL ORDER BY module_id,work_key",
            )?;
            let rows = stmt.query_map([task_id], |row| {
                Ok(LandedWorkerResult {
                    module: row.get(0)?,
                    key: row.get(1)?,
                    delivered_at: row.get(2)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn settle_landed_worker_results(
        &self,
        task_id: &str,
        session: &str,
        task_window: i64,
        results: &[LandedWorkerResult],
        at: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let mut settled = 0;
            for result in results {
                settled += tx.execute(
                    "UPDATE awaited_work SET result_consumed_at_ms=?7
                     WHERE owner_kind='worker' AND owner_id=?1 AND module_id=?4 AND work_key=?5
                       AND state IN ('done','failed','lost') AND delivered_at_ms=?6
                       AND result_dropped_at_ms IS NULL AND result_consumed_at_ms IS NULL
                       AND delivered_at_ms<?7
                       AND EXISTS (SELECT 1 FROM manager_task t WHERE t.background_task_id=?1
                         AND t.session_id=?2 AND COALESCE(t.started_at,t.time_created)=?3
                         AND t.task_state IN ('running','starting') AND t.finalized_at IS NULL)",
                    params![
                        task_id,
                        session,
                        task_window,
                        result.module,
                        result.key,
                        result.delivered_at,
                        at
                    ],
                )?;
            }
            tx.commit()?;
            Ok(settled)
        })
    }

    pub fn has_late_worker_result_receipts(
        &self,
        task_id: &str,
        started_at: i64,
        turn_at: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM awaited_work
                 WHERE owner_kind='worker' AND owner_id=?1 AND opened_at_ms>=?2
                   AND state IN ('done','failed','lost') AND delivered_at_ms>=?3
                   AND result_dropped_at_ms IS NULL AND sidekick_inline=0)",
                params![task_id, started_at, turn_at],
                |r| r.get(0),
            )
        })
    }

    /// Use the presentation time from Broca, not the time core polled send.status.
    /// Only a landed result on this exact inbox send may be restamped.
    pub fn repair_worker_result_receipts(
        &self,
        task_id: &str,
        session_id: &str,
        started_at: i64,
        receipts: &[(&str, i64)],
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let mut changed = 0;
            for (send_id, presented_at) in receipts {
                changed += tx.execute(
                    "UPDATE awaited_work AS w SET delivered_at_ms=?5
                       WHERE w.owner_kind='worker' AND w.owner_id=?1 AND w.opened_at_ms>=?3
                         AND w.state IN ('done','failed','lost') AND w.result_dropped_at_ms IS NULL
                         AND w.sidekick_inline=0 AND w.notice_inbox_id IS NULL
                         AND w.ended_at_ms<=?5 AND w.delivered_at_ms>?5
                         AND EXISTS (SELECT 1 FROM manager_task t WHERE t.background_task_id=?1
                               AND t.session_id=?2 AND COALESCE(t.started_at,t.time_created)=?3
                               AND t.task_state IN ('running','starting') AND t.finalized_at IS NULL)
                         AND EXISTS (SELECT 1 FROM inbox_attempt a JOIN inbox_item i ON i.attempt_id=a.attempt_id
                               WHERE a.send_id=?4 AND a.adapter='broca' AND i.target_kind='worker'
                                 AND i.target_id=?1 AND i.family='awaited_work_result'
                                 AND i.state='landed' AND i.landing_kind='body'
                                 AND json_extract(i.source_json,'$.progress_seq') IS NULL
                                 AND json_extract(i.source_json,'$.module')=w.module_id
                                 AND json_extract(i.source_json,'$.work_key')=w.work_key)",
                    params![task_id, session_id, started_at, send_id, presented_at],
                )?;
            }
            tx.commit()?;
            Ok(changed)
        })
    }

    /// Record a turn on the worker's current session that follows delivery.
    /// Equality does not count: the turn can precede delivery in the same ms.
    pub fn acknowledge_awaited_work_turn(
        &self,
        task_id: &str,
        session_id: &str,
        turn_watermark: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            conn.prepare_cached(
                "UPDATE awaited_work SET result_consumed_at_ms = ?2
                 WHERE owner_kind = 'worker' AND owner_id = ?1
                   AND result_consumed_at_ms IS NULL AND delivered_at_ms < ?2
                   AND EXISTS (SELECT 1 FROM manager_task
                       WHERE background_task_id = ?1 AND session_id = ?3 AND finalized_at IS NULL)",
            )?
            .execute(params![task_id, turn_watermark, session_id])
        })
    }

    /// Keep key tombstones independently of text. Neither age nor a worker's
    /// temporary pause or revivable terminal state releases a pending result.
    /// Each pass takes up to `limit` delete candidates and `limit` clear candidates.
    pub fn prune_awaited_work(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<AwaitedWorkPrune, CoreStoreError> {
        self.prune_awaited_work_reporting_deleted(now, limit)
            .map(|(prune, _)| prune)
    }

    /// [`Self::prune_awaited_work`], also returning the `(module_id, work_key)` of
    /// every row it deleted, so the caller can remove files kept for those items.
    pub fn prune_awaited_work_reporting_deleted(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<(AwaitedWorkPrune, Vec<(String, String)>), CoreStoreError> {
        let deleted = self.apply_awaited_work_retention(
            now,
            now.saturating_sub(ITEM_RETENTION_MS),
            limit,
            "awaited_work",
            PRUNABLE_ITEM,
            "DELETE FROM awaited_work",
        )?;
        let cleared = self.apply_awaited_work_retention(
            now,
            now.saturating_sub(DELIVERED_RETENTION_MS),
            limit,
            CLEAR_SOURCE,
            CLEARABLE_PAYLOAD,
            CLEAR_PAYLOAD,
        )?;
        let prune = AwaitedWorkPrune {
            deleted: deleted.len(),
            cleared: cleared.len(),
        };
        Ok((prune, deleted))
    }

    /// The keys among `keys` that still have an `awaited_work` row for `module_id`.
    pub fn awaited_work_keys_present(
        &self,
        module_id: &str,
        keys: &[&str],
    ) -> Result<std::collections::HashSet<String>, CoreStoreError> {
        if keys.is_empty() {
            return Ok(Default::default());
        }
        let keys = serde_json::to_string(keys).map_err(|e| CoreStoreError::new(e.to_string()))?;
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT work_key FROM awaited_work
                 WHERE module_id = ?1 AND work_key IN (SELECT value FROM json_each(?2))",
            )?
            .query_map(params![module_id, keys], |row| row.get(0))?
            .collect()
        })
    }

    /// `source` names the table, with any index the candidate search must use;
    /// the write that rechecks each candidate looks it up by key.
    fn apply_awaited_work_retention(
        &self,
        now: i64,
        cutoff: i64,
        limit: usize,
        source: &str,
        eligible: &str,
        change: &str,
    ) -> Result<Vec<(String, String)>, CoreStoreError> {
        // Search without holding the writer: old rows can still have a progress
        // notice or an unconsumed result. Recheck before writing because the row
        // or its owner can change after the read.
        let candidates = self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(&candidate_sql(source, eligible))?;
            let rows = stmt.query_map(
                params![cutoff, i64::try_from(limit).unwrap_or(i64::MAX)],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let sql = format!("{change} WHERE module_id = ?2 AND work_key = ?3 AND {eligible}");
        let mut changed = Vec::new();
        for batch in candidates.chunks(WRITE_BATCH) {
            changed.extend(self.with_conn(|conn| {
                let tx = crate::board_generations::transaction_with_behavior(
                    conn,
                    TransactionBehavior::Immediate,
                )?;
                let mut batch_changed = Vec::new();
                {
                    let mut stmt = tx.prepare_cached(&sql)?;
                    for (module, key) in batch {
                        if stmt.execute(params![cutoff, module, key])? > 0 {
                            batch_changed.push((module.clone(), key.clone()));
                        }
                    }
                }
                tx.commit_at(now)?;
                Ok(batch_changed)
            })?);
        }
        Ok(changed)
    }
}

/// The retention step's candidate search, oldest end first.
fn candidate_sql(source: &str, eligible: &str) -> String {
    format!(
        "SELECT module_id, work_key FROM {source} WHERE {eligible}
         ORDER BY ended_at_ms, rowid LIMIT +?2"
    )
}
