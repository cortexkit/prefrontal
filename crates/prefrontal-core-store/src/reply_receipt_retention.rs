//! Retention for the reply receipts that let a replayed tool or sink call get
//! its first reply back instead of running twice.
//!
//! A receipt is needed only while its caller can still replay the same call.
//! Each row records when it was saved (`created_at`); rows saved before the
//! column existed have NULL there and count as saved when the migration ran,
//! which a one-row epoch table records, so they get the full window too.

use std::time::{Duration, Instant};

use rusqlite::params;

use crate::retention_writer_budget::{apply_prefix, WRITE_BUDGET};
use crate::{AlfonsoCoreStore, CoreStoreError};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// How long a `say` tool reply is kept for a replayed call. A runner replays a
/// tool call while its turn is still being recovered, which ends well within a
/// day; a week leaves room for a turn recovered after a long outage.
pub const SAY_TOOL_REPLY_REPLAY_WINDOW_MS: i64 = 7 * DAY_MS;

/// How long a flow sink receipt is kept for a replayed call. Basal replays a
/// sink call only inside the flow run that made it, and every run has a hard
/// deadline of at most 24 hours. A week covers that cap with room for a run
/// whose deadline close is itself retried.
pub const FLOW_SINK_RECEIPT_REPLAY_WINDOW_MS: i64 = 7 * DAY_MS;

/// Rows one writer transaction deletes.
const BATCH: usize = 256;

/// Batches one retention pass takes per table. The first pass after the
/// migration may find tens of thousands of rows due at once; later passes
/// continue where it stopped, so no pass holds the writer for long.
const BATCHES_PER_PASS: usize = 8;

struct ReceiptTable {
    table: &'static str,
    epoch: Option<&'static str>,
    window_ms: i64,
}

const TABLES: [ReceiptTable; 4] = [
    ReceiptTable {
        table: "say_tool_reply",
        epoch: Some("say_tool_reply_epoch"),
        window_ms: SAY_TOOL_REPLY_REPLAY_WINDOW_MS,
    },
    ReceiptTable {
        table: "flow_sink_receipt",
        epoch: Some("flow_sink_receipt_epoch"),
        window_ms: FLOW_SINK_RECEIPT_REPLAY_WINDOW_MS,
    },
    ReceiptTable {
        table: "accepted_before",
        epoch: None,
        window_ms: crate::restored::accepted_before::RETENTION_MS,
    },
    ReceiptTable {
        table: "mail_notice_batch",
        epoch: None,
        window_ms: crate::mail_notice::BATCH_REPLAY_WINDOW_MS,
    },
];

/// Every table's candidate query, for the forced-index plan check, which can't
/// run a query that still holds its `{table}` placeholders.
#[cfg(test)]
pub(crate) fn candidate_sqls() -> Vec<String> {
    TABLES.iter().map(ReceiptTable::candidates_sql).collect()
}

impl ReceiptTable {
    /// Up to `?2` rows saved before `?1`. A NULL `created_at` counts as the
    /// migration time; NULLs sort first in the `created_at` index, so both
    /// kinds are found by seeking it.
    fn candidates_sql(&self) -> String {
        if self.table == "mail_notice_batch" {
            return "SELECT rowid FROM mail_notice_batch INDEXED BY mail_notice_batch_created_at
                      WHERE state<>'waiting' AND recorded_at_ms < ?1 LIMIT +?2"
                .into();
        }
        let Some(epoch) = self.epoch else {
            return "SELECT rowid FROM accepted_before INDEXED BY accepted_before_exchanged_at
                      WHERE exchanged_at_ms < ?1 LIMIT +?2"
                .into();
        };
        format!(
            "SELECT rowid FROM {table} INDEXED BY {table}_created_at
              WHERE created_at IS NULL AND (SELECT migrated_at FROM {epoch}) < ?1
             UNION ALL
             SELECT rowid FROM {table} INDEXED BY {table}_created_at
              WHERE created_at < ?1
             LIMIT +?2",
            table = self.table,
        )
    }

    fn delete_sql(&self) -> String {
        if self.table == "mail_notice_batch" {
            return "DELETE FROM mail_notice_batch WHERE rowid=?2 AND state<>'waiting' AND recorded_at_ms < ?1".into();
        }
        let Some(epoch) = self.epoch else {
            return "DELETE FROM accepted_before WHERE rowid=?2 AND exchanged_at_ms < ?1".into();
        };
        format!(
            "DELETE FROM {table} WHERE rowid=?2 AND (created_at < ?1 OR
              (created_at IS NULL AND (SELECT migrated_at FROM {epoch}) < ?1))",
            table = self.table,
        )
    }
}

impl AlfonsoCoreStore {
    /// Delete reply receipts past their replay window, at most
    /// `BATCHES_PER_PASS` batches of `BATCH` rows per table, releasing the
    /// writer between batches. A reader probe first means a pass with nothing
    /// due takes no writer. Returns the rows deleted.
    pub fn prune_reply_receipts(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.prune_reply_receipts_with_budget(now, WRITE_BUDGET)
    }

    fn prune_reply_receipts_with_budget(
        &self,
        now: i64,
        budget: Duration,
    ) -> Result<usize, CoreStoreError> {
        let mut pruned = 0;
        for table in &TABLES {
            let cutoff = now.saturating_sub(table.window_ms);
            let select = table.candidates_sql();
            let delete = table.delete_sql();
            let mut batches_left = BATCHES_PER_PASS;
            while batches_left > 0 {
                let candidates: Vec<i64> = self.with_read(|conn| {
                    conn.prepare_cached(&select)?
                        .query_map(params![cutoff, BATCH as i64], |row| row.get(0))?
                        .collect()
                })?;
                if candidates.is_empty() {
                    break;
                }
                let mut consumed = 0;
                while consumed < candidates.len() && batches_left > 0 {
                    let (deleted, checked) = self.with_conn(|conn| {
                        let deadline = Instant::now() + budget;
                        let tx = conn.unchecked_transaction()?;
                        let result = {
                            let mut delete = tx.prepare_cached(&delete)?;
                            apply_prefix(&candidates[consumed..], deadline, |id| {
                                delete.execute(params![cutoff, id])
                            })?
                        };
                        tx.commit()?;
                        Ok(result)
                    })?;
                    pruned += deleted;
                    consumed += checked;
                    batches_left -= 1;
                }
                if candidates.len() < BATCH {
                    break;
                }
            }
        }
        Ok(pruned)
    }
}

#[cfg(test)]
#[path = "reply_receipt_retention_tests.rs"]
mod tests;
