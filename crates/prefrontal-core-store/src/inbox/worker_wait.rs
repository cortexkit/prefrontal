//! Recovery's view of notices still in core's custody, including awaited-work notices.

use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone)]
pub struct WorkerHeldItem {
    pub name: String,
    pub refusal: Option<String>,
}

impl AlfonsoCoreStore {
    pub fn worker_has_open_ask(&self, task: &str, session: &str) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_requests
            WHERE (task_id=?1 OR asker_session_id=?2) AND answered_at IS NULL
            AND canceled_at IS NULL AND auto_proceeded_at IS NULL)
            OR EXISTS(SELECT 1 FROM held_worker_ask WHERE task_id=?1 AND state IN ('held','published'))",
                (task, session),
                |r| r.get(0),
            )
        })
    }

    pub fn inbox_worker_held(&self, task: &str) -> Result<Vec<WorkerHeldItem>, CoreStoreError> {
        self.with_conn(|c| {
            let held = c
                .prepare(
                    "SELECT i.item_id || ' (' || i.family || ')',r.reason
                 FROM inbox_item i LEFT JOIN inbox_target_refusal r ON r.item_id=i.item_id
                 WHERE i.target_kind='worker' AND i.target_id=?1 AND i.state='pending'
                 ORDER BY i.insert_seq",
                )?
                .query_map([task], |r| {
                    Ok(WorkerHeldItem {
                        name: r.get(0)?,
                        refusal: r.get(1)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(held)
        })
    }
}
