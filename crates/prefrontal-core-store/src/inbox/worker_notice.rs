use cortexkit_role_agent_inbox::post::{Attention, Notice};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};

use super::{decode, encode, item::insert_tx, InboxContext, InboxItem, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const WORKER_NOTICE: &str = "worker_notice";

/// Progress and questions about a finished execution cannot help its owner act.
/// A task can finish before its work item is settled, and settlement can close
/// an execution even if its manager task has not recorded completion yet.
pub(super) fn source_finished(conn: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    let task: Option<String> = match item.family.as_str() {
        WORKER_NOTICE => item.source["task_id"].as_str().map(str::to_owned),
        "ask_wake" | "parent_question_reminder" => conn
            .query_row(
                "SELECT task_id FROM ask_requests WHERE request_id=?1 AND recipient_kind='parent_session'",
                [item.source["key"].as_str()],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten(),
        _ => None,
    };
    let Some(task) = task else { return Ok(false) };
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1
             AND (COALESCE(task_state,status_snapshot) IN ('completed','error','cancelled','timeout','interrupt')
                  OR finalized_at IS NOT NULL OR recovery_state='terminal'))
           OR EXISTS(SELECT 1 FROM work_item_executions WHERE background_task_id=?1
             AND adoption_state IS NULL AND terminal_state IS NOT NULL)",
        [task],
        |row| row.get(0),
    )
}

pub fn worker_notice_context(task: &str) -> InboxContext {
    context(task, Attention::Wake)
}

fn context(task: &str, maximum_attention: Attention) -> InboxContext {
    InboxContext::namespaced(
        "core",
        WORKER_NOTICE,
        &format!("worker_notice:{task}"),
        maximum_attention,
        true,
    )
}

// Keep the sender predicates first: inbox_item_sender bounds the rolling count
// to one worker's notices, including editions retired by replacement.
pub const WORKER_NOTICE_COUNTS_SQL: &str = "SELECT count(*),
    coalesce(sum(created_at_ms>?4 AND json_extract(source_json,'$.requested_severity')='urgent'),0)
    FROM inbox_item WHERE principal='core' AND delegated_source=?1
      AND target_kind='head' AND target_id=?2 AND created_at_ms>?3";

impl AlfonsoCoreStore {
    pub fn inbox_attempt_has_urgent_worker_notice(
        &self,
        attempt_id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i ON i.item_id=m.item_id
             WHERE m.attempt_id=?1 AND i.family='worker_notice'
               AND json_extract(i.source_json,'$.delivered_severity')='urgent')",
            [attempt_id], |row| row.get(0)))
    }

    /// Replays precede validation; counting and central inbox acceptance share
    /// the writer transaction so concurrent sends cannot overshoot either limit.
    pub fn inbox_send_worker_notice(
        &self,
        task: &str,
        head: &str,
        client_id: Option<&str>,
        prepare: impl FnOnce() -> Result<String, &'static str>,
        render: impl FnOnce(&str) -> (Notice, String),
        clock: impl FnOnce() -> i64,
    ) -> Result<Result<Value, String>, CoreStoreError> {
        self.with_inbox_writer("worker_notice", |conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let source = format!("worker_notice:{task}");
            let idempotency = client_id.map(|id| format!("client:{id}"));
            if let Some(key) = &idempotency {
                if let Some(reply) = tx.query_row(
                    "SELECT result_json FROM inbox_receipt WHERE principal='core' AND delegated_source=?1
                     AND target_kind='head' AND target_id=?2 AND idempotency_key=?3",
                    params![source, head, key], |row| row.get::<_, String>(0),
                ).optional()? {
                    return Ok(Ok(decode(reply)?));
                }
            }
            let requested = match prepare() {
                Ok(severity) => severity,
                Err(code) => return Ok(Err(code.into())),
            };
            let now = clock();
            let (daily, hourly): (i64, i64) = tx.query_row(WORKER_NOTICE_COUNTS_SQL,
                params![source, head, now - 86_400_000, now - 3_600_000],
                |row| Ok((row.get(0)?, row.get(1)?)))?;
            let (delivered, limited) = if daily >= 20 {
                ("info", Some("daily"))
            } else if requested == "urgent" && hourly >= 3 {
                ("attention", Some("urgent_hourly"))
            } else {
                (requested.as_str(), None)
            };
            let (mut notice, title) = render(delivered);
            notice.idempotency_key = match idempotency {
                Some(key) => key,
                None => crate::mint_id(&tx, "worker-notice-send-")?,
            };
            notice.attention = if delivered == "info" { Attention::Ride } else { Attention::Wake };
            // A replaced edition cannot preserve a wake after a rate lowering.
            let context = context(task, notice.attention).with_source(json!({
                "task_id":task, "requested_severity":requested, "delivered_severity":delivered,
                "title":title,
            }), false);
            let reply = match insert_tx(&tx, &context, &InboxTarget::Head(head.into()), &notice, &[], now)? {
                Ok(reply) => serde_json::to_value(reply).unwrap(),
                Err(error) => return Ok(Err(error.code.as_str().into())),
            };
            let mut reply = reply;
            reply["workerNotice"] = json!(true);
            reply["deliveredSeverity"] = json!(delivered);
            reply["rateLimited"] = json!(limited);
            tx.execute("UPDATE inbox_receipt SET result_json=?4 WHERE principal='core'
                AND delegated_source=?1 AND target_kind='head' AND target_id=?2 AND idempotency_key=?3",
                params![source, head, notice.idempotency_key, encode(&reply)?])?;
            tx.commit()?;
            Ok(Ok(reply))
        })
    }
}
