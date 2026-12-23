//! Dispatch history used to carry saved work into campaign retries.

use prefrontal_core::work_graph::types::WorkDispatchIntent;
use rusqlite::{params, OptionalExtension};

use super::{err, row_to_dispatch_intent, WorkGraphStoreError};
use crate::AlfonsoCoreStore;

impl AlfonsoCoreStore {
    /// The continuation candidate named by the most recent re-arm. A re-arm
    /// that names no execution starts fresh instead of carrying earlier work.
    pub fn rearm_continuation_task(
        &self,
        item_id: &str,
        revision: i64,
    ) -> Result<Option<String>, WorkGraphStoreError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT continue_bg_task_id FROM work_rearm_saga
                     WHERE item_id=?1 AND campaign_revision=?2
                     ORDER BY created_at DESC, rowid DESC LIMIT 1",
                    params![item_id, revision],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()
        })
        .map_err(err)
        .map(|row| row.flatten())
    }

    /// The anchored dispatch and earlier attempts from the same era, newest first.
    /// An era is one campaign revision's attempts between re-arms. When a re-arm
    /// retires those attempts it gives them the same `superseded_at` timestamp.
    pub fn campaign_retry_attempts_through(
        &self,
        task_id: &str,
    ) -> Result<Vec<WorkDispatchIntent>, WorkGraphStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(
                "SELECT attempt.* FROM work_dispatch_intent AS anchor
                 JOIN work_dispatch_intent AS attempt ON attempt.item_id=anchor.item_id
                   AND attempt.campaign_revision=anchor.campaign_revision
                   AND attempt.superseded_at IS anchor.superseded_at
                   AND attempt.ordinal<=anchor.ordinal
                 WHERE anchor.bg_task_id=?1 ORDER BY attempt.ordinal DESC",
            )?;
            let attempts = statement
                .query_map(params![task_id], row_to_dispatch_intent)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(attempts)
        })
        .map_err(err)
    }
}
