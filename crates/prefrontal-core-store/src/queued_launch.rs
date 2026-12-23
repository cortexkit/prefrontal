//! Durable, hourly owner notices for launches that have not acquired a slot.

use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use crate::{inbox::CoreNotice, AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    /// Commit the inbox item and its throttle watermark together. A restart cannot
    /// repeat an accepted notice or lose the notice after advancing the watermark.
    pub fn record_queued_launch_notice(
        &self,
        task: &str,
        text: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let row: Option<(String, i64, Option<String>, Option<String>)> = tx.query_row(
                "SELECT parent_session_id, queued_at, progress_json, model_json FROM manager_task
                 WHERE background_task_id=?1 AND task_state='pending' AND started_at IS NULL
                   AND session_id IS NULL AND finalized_at IS NULL
                   AND parent_session_id IS NOT NULL AND queued_at<=?2",
                params![task, now - 600_000],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            ).optional()?;
            let Some((parent, queued_at, progress, model_json)) = row else { return Ok(false); };
            let mut progress: Value = progress.and_then(|s| serde_json::from_str(&s).ok())
                .filter(Value::is_object).unwrap_or_else(|| json!({}));
            let last = &progress["queueNotice"];
            if last["at"].as_i64().is_some_and(|at| now.saturating_sub(at) < 3_600_000) {
                return Ok(false);
            }
            let sequence = last["sequence"].as_u64().unwrap_or(0) + 1;
            let notice = CoreNotice {
                family: "worker_queue",
                idempotency_key: format!("worker_queue:{task}:{queued_at}:{sequence}"),
                text: text.into(),
                read_more: format!("work show for execution {task}"),
                source: json!({"taskId":task, "currentness":{"kind":"worker_queue", "task_id":task, "queued_at":queued_at, "model_json":model_json}}),
                template: None,
                slots: Default::default(),
                replace_key: None,
                attention: Attention::Wake,
            };
            let outcome = crate::inbox::insert_for_session_tx(&tx, Some(task), &parent, &notice, now)?;
            let inserted = matches!(outcome, crate::inbox::CoreNoticeOutcome::Inserted { .. });
            if inserted {
                progress["queueNotice"] = json!({"at":now,"sequence":sequence});
                tx.execute("UPDATE manager_task SET progress_json=?2, row_version=row_version+1 WHERE background_task_id=?1",
                    params![task, progress.to_string()])?;
            }
            tx.commit()?;
            Ok(inserted)
        })
    }
}
