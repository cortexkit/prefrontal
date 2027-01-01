//! Dispatch history used to carry saved work into campaign retries.

use prefrontal_core::{
    manager::SPEND_CONTINUATION_MODEL_UNAVAILABLE, work_graph::types::WorkDispatchIntent,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use super::{err, row_to_dispatch_intent, WorkGraphStoreError};
use crate::AlfonsoCoreStore;

pub(super) fn rearm_retry_source_conn(
    conn: &Connection,
    item_id: &str,
    revision: i64,
    superseded_at: Option<i64>,
    allow_other_failures: bool,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT CASE WHEN ?4 OR task.terminal_reason=?5 THEN attempt.bg_task_id END
         FROM work_dispatch_intent attempt
         LEFT JOIN manager_task task ON task.background_task_id=attempt.bg_task_id
         WHERE attempt.item_id=?1 AND attempt.campaign_revision=?2 AND attempt.superseded_at IS ?3
         ORDER BY attempt.ordinal DESC LIMIT 1",
        params![
            item_id,
            revision,
            superseded_at,
            allow_other_failures,
            SPEND_CONTINUATION_MODEL_UNAVAILABLE
        ],
        |row| row.get::<_, Option<String>>(0),
    )
    .optional()
    .map(Option::flatten)
}

impl AlfonsoCoreStore {
    /// An automatic move uses its effect ID as the re-arm key. Its launch
    /// survives even if the old checkout had no work worth carrying.
    pub fn rearm_model_move_launch(
        &self,
        item_id: &str,
        rearm_at: i64,
    ) -> Result<Option<Value>, WorkGraphStoreError> {
        let payload = self
            .with_read(|conn| {
                conn.query_row(
                    "SELECT effect.payload_json FROM work_rearm_saga saga
                     JOIN effect_intent effect ON effect.effect_id=saga.idempotency_key
                     WHERE saga.item_id=?1 AND saga.rearm_at=?2 AND effect.effect_type='quota_model_move'",
                    params![item_id, rearm_at],
                    |row| row.get::<_, String>(0),
                )
                .optional()
            })
            .map_err(err)?;
        let payload: Option<Value> = payload
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|error| WorkGraphStoreError(error.to_string()))?;
        Ok(payload
            .filter(|payload| payload["selected"] == true && payload["itemId"] == item_id)
            .and_then(|payload| payload.get("launch").cloned()))
    }

    /// Find the worker whose original model could not resume. The owner's answers to
    /// that worker's questions still apply even if none of its Git changes are carried.
    pub fn rearm_spend_failure_source(
        &self,
        item_id: &str,
        revision: i64,
        rearm_at: i64,
    ) -> Result<Option<String>, WorkGraphStoreError> {
        self.with_read(|conn| {
            rearm_retry_source_conn(conn, item_id, revision, Some(rearm_at), false)
        })
        .map_err(err)
    }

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
