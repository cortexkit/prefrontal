//! The durable handoff between awaited work and the inbox.

use cortexkit_role_agent_orchestrator::params::NoticeRecord;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::inbox::{insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxItem, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
#[path = "pending_admissions_tests.rs"]
mod tests;

pub const AWAITED_WORK_RESULT: &str = "awaited_work_result";
pub const IDLE_RESULT_TURN_MODE: &str = "awaited_work_idle_start";

pub fn is_terminal_result_notice(item: &InboxItem) -> bool {
    item.family == AWAITED_WORK_RESULT
        && item
            .source
            .get("progress_seq")
            .is_some_and(serde_json::Value::is_null)
}

const PENDING_RESULT: &str = "state IN ('done', 'failed', 'lost') AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL";
const SUPERSEDABLE_PROGRESS: &str = "handed_progress_seq IS NOT NULL AND EXISTS (
    SELECT 1 FROM inbox_item WHERE item_id = awaited_work.notice_inbox_id AND state = 'pending'
)";

// SQLite can prefer scanning the primary-key index to order the union. Pin
// both partial indexes so each branch scans only its admission candidates.
const PENDING_ADMISSIONS_SQL: &str = "
    SELECT module_id, work_key, owner_id, owner_kind = 'worker'
    FROM awaited_work INDEXED BY awaited_work_pending_admission
    WHERE notice_inbox_id IS NULL AND (
        handed_progress_seq IS NOT NULL OR progress_text IS NOT NULL OR
        (state IN ('done', 'failed', 'lost') AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL)
    )
    UNION
    SELECT module_id, work_key, owner_id, owner_kind = 'worker'
    FROM awaited_work INDEXED BY awaited_work_pending_supersession
    WHERE state IN ('done', 'failed', 'lost') AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL
      AND notice_inbox_id IS NOT NULL AND handed_progress_seq IS NOT NULL AND EXISTS (
          SELECT 1 FROM inbox_item WHERE item_id = awaited_work.notice_inbox_id AND state = 'pending'
      )
    ORDER BY module_id, work_key";

#[derive(Debug)]
pub struct PendingNotice {
    module: String,
    key: String,
    owner: String,
    worker: bool,
}

impl PendingNotice {
    pub fn worker_id(&self) -> Option<&str> {
        self.worker.then_some(&self.owner)
    }
}

#[derive(Debug)]
pub struct HandedNotice {
    pub module: String,
    pub key: String,
    pub label: String,
    pub outcome: String,
    pub text: Option<String>,
    pub more: Option<String>,
    pub rest_not_kept: bool,
    pub sidekick_show_more: bool,
    pub progress_seq: Option<i64>,
    pub notice_record: Option<NoticeRecord>,
    pub card_id: Option<String>,
    opened_at_ms: i64,
}

impl HandedNotice {
    pub fn idempotency_key(&self) -> String {
        let kind = self
            .progress_seq
            .map_or_else(|| json!("result"), |n| json!(["progress", n]));
        // An inbox receipt can outlive a pruned job. Include the opening so a
        // later job with the same work key cannot replay the earlier receipt.
        let tuple = json!([self.module, self.key, self.opened_at_ms, kind]).to_string();
        format!(
            "{AWAITED_WORK_RESULT}:{:x}",
            Sha256::digest(tuple.as_bytes())
        )
    }
}

impl AlfonsoCoreStore {
    pub fn awaited_work_pending_admissions(&self) -> Result<Vec<PendingNotice>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(PENDING_ADMISSIONS_SQL)?;
            let rows = stmt.query_map([], |r| {
                Ok(PendingNotice {
                    module: r.get(0)?,
                    key: r.get(1)?,
                    owner: r.get(2)?,
                    worker: r.get(3)?,
                })
            })?;
            rows.collect()
        })
    }

    /// Promote the latest staged progress, or hand off the result if no progress
    /// remains. Commit before the caller tries to put these bytes in the inbox.
    pub fn hand_off_awaited_work_notice(
        &self,
        pending: &PendingNotice,
        worker_session: Option<&str>,
        now: i64,
    ) -> Result<Option<HandedNotice>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if target(&tx, pending, worker_session)?.is_none() {
                return Ok(None);
            }
            supersede_pending_progress(&tx, pending, now)?;
            tx.execute(
                "UPDATE awaited_work SET handed_progress_seq = progress_seq,
                     handed_progress_text = progress_text,
                     handed_progress_notice_record_writer = progress_notice_record_writer,
                     handed_progress_notice_record_id = progress_notice_record_id,
                     handed_progress_card_id = card_id,
                     progress_text = NULL, progress_notice_record_writer = NULL,
                     progress_notice_record_id = NULL
                 WHERE module_id = ?1 AND work_key = ?2 AND state = 'open'
                   AND notice_inbox_id IS NULL AND handed_progress_seq IS NULL
                   AND progress_text IS NOT NULL",
                params![pending.module, pending.key],
            )?;
            tx.execute(
                &format!("UPDATE awaited_work SET result_handed_off_at_ms = ?3
                 WHERE module_id = ?1 AND work_key = ?2 AND {PENDING_RESULT}
                   AND handed_progress_seq IS NULL AND result_handed_off_at_ms IS NULL"),
                params![pending.module, pending.key, now],
            )?;
            let notice = tx.query_row(
                &format!("SELECT label, state, summary, more, rest_not_kept, handed_progress_seq,
                            handed_progress_text, opened_at_ms,
                            CASE WHEN handed_progress_seq IS NOT NULL
                              THEN handed_progress_notice_record_writer ELSE notice_record_writer END,
                             CASE WHEN handed_progress_seq IS NOT NULL
                               THEN handed_progress_notice_record_id ELSE notice_record_id END,
                             sidekick_show_more,
                             CASE WHEN handed_progress_seq IS NOT NULL
                               THEN handed_progress_card_id ELSE card_id END
                   FROM awaited_work WHERE module_id = ?1 AND work_key = ?2 AND notice_inbox_id IS NULL
                     AND (handed_progress_seq IS NOT NULL OR ({PENDING_RESULT} AND result_handed_off_at_ms IS NOT NULL))"),
                params![pending.module, pending.key],
                |r| {
                    let progress: Option<i64> = r.get(5)?;
                    let notice_record = r.get::<_, Option<String>>(8)?
                        .zip(r.get::<_, Option<String>>(9)?)
                        .map(|(writer, id)| NoticeRecord::new(writer, id));
                    Ok(HandedNotice {
                        module: pending.module.clone(),
                        key: pending.key.clone(),
                        label: r.get(0)?,
                        outcome: if progress.is_some() { "progress".into() } else { r.get(1)? },
                        text: if progress.is_some() { r.get(6)? } else { r.get(2)? },
                        more: if progress.is_some() { None } else { r.get(3)? },
                         rest_not_kept: progress.is_none() && r.get(4)?,
                         sidekick_show_more: progress.is_none() && r.get(10)?,
                        progress_seq: progress,
                        notice_record,
                        card_id: r.get(11)?,
                        opened_at_ms: r.get(7)?,
                    })
                },
            ).optional()?;
            tx.commit()?;
            Ok(notice)
        })
    }

    /// Inbox admission and its linkage to the ledger commit together. Queueing
    /// the result does not release either the completion hold or the reminder hold.
    pub fn admit_awaited_work_notice(
        &self,
        pending: &PendingNotice,
        handed: &HandedNotice,
        worker_session: Option<&str>,
        notice: &CoreNotice,
        now: i64,
    ) -> Result<Option<CoreNoticeOutcome>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let Some(target) = target(&tx, pending, worker_session)? else {
                return Ok(None);
            };
            let eligible = tx.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM awaited_work
                  WHERE module_id = ?1 AND work_key = ?2 AND opened_at_ms = ?3
                    AND notice_inbox_id IS NULL AND handed_progress_seq IS ?4
                    AND (?4 IS NOT NULL OR ({PENDING_RESULT} AND result_handed_off_at_ms IS NOT NULL)))"),
                params![pending.module, pending.key, handed.opened_at_ms, handed.progress_seq],
                |r| r.get::<_, bool>(0),
            )?;
            if !eligible {
                return Ok(None);
            }
            let outcome = insert_core_notice_tx(&tx, &target, notice, now)?;
            if let CoreNoticeOutcome::Inserted { item_id, .. } = &outcome {
                tx.execute(
                    "UPDATE awaited_work SET notice_inbox_id = ?3 WHERE module_id = ?1 AND work_key = ?2",
                    params![pending.module, pending.key, item_id],
                )?;
            }
            tx.commit()?;
            Ok(Some(outcome))
        })
    }
}

fn supersede_pending_progress(
    tx: &Transaction<'_>,
    pending: &PendingNotice,
    now: i64,
) -> rusqlite::Result<()> {
    // Only progress still pending in the inbox can be replaced. If a delivery
    // attempt already owns the notice, let that attempt finish first.
    let id: Option<String> = tx
        .query_row(
            &format!(
                "SELECT notice_inbox_id FROM awaited_work WHERE module_id=?1 AND work_key=?2
                       AND ({PENDING_RESULT}) AND {SUPERSEDABLE_PROGRESS}"
            ),
            params![pending.module, pending.key],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(id) = id {
        crate::inbox::retire_pending_notice_tx(tx, &id, now)?;
        tx.execute(
            "UPDATE awaited_work SET notice_inbox_id=NULL, handed_progress_seq=NULL,
                 handed_progress_text=NULL, handed_progress_notice_record_writer=NULL,
                  handed_progress_notice_record_id=NULL, handed_progress_card_id=NULL
              WHERE module_id=?1 AND work_key=?2",
            params![pending.module, pending.key],
        )?;
    }
    Ok(())
}

fn target(
    conn: &Connection,
    pending: &PendingNotice,
    worker_session: Option<&str>,
) -> rusqlite::Result<Option<InboxTarget>> {
    if pending.worker {
        if worker_session_matches(conn, &pending.owner, worker_session)? {
            return Ok(Some(InboxTarget::Worker(pending.owner.clone())));
        }
        return Ok(None);
    }
    head_target(conn, &pending.owner)
}

pub(crate) fn head_target(conn: &Connection, scope: &str) -> rusqlite::Result<Option<InboxTarget>> {
    conn.query_row(
        "SELECT s.agent_id FROM session_scope s LEFT JOIN agent a USING (agent_id)
         WHERE s.scope_ref = ?1 AND s.kind = 'head' AND s.agent_id IS NOT NULL
           AND a.terminal_reason IS NULL
           AND ((s.removed_at IS NULL AND s.bound_session IS NOT NULL)
                OR (a.agent_id IS NOT NULL AND EXISTS (
                    SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id = s.agent_id)))",
        [scope],
        |r| r.get(0),
    )
    .optional()
    .map(|agent| agent.map(InboxTarget::Head))
}

/// A moved head's scope is already removed, so retiring the agent cannot
/// trigger the ordinary scope-removal sweep for its remaining work.
pub(crate) fn end_moved_head(conn: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO awaited_work_owner_end
         SELECT 'head', s.scope_ref, ?2 FROM session_scope s
         JOIN agent_move_tombstone t USING (agent_id)
         WHERE s.agent_id = ?1 AND s.kind = 'head' AND s.removed_at IS NOT NULL",
        params![agent, now],
    )?;
    Ok(())
}

/// Recheck the session and pause under the inbox writer after the producer or
/// scheduler checked readiness. A concurrent rebind must not use the old session.
pub(crate) fn worker_session_matches(
    conn: &Connection,
    task: &str,
    session: Option<&str>,
) -> rusqlite::Result<bool> {
    let Some(session) = session else {
        return Ok(false);
    };
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id = ?1 AND session_id = ?2
             AND finalized_at IS NULL AND COALESCE(task_state, status_snapshot) IN ('running', 'starting')
             AND NOT EXISTS (SELECT 1 FROM manager_task_pause WHERE background_task_id = ?1 AND resumed_at IS NULL))",
        params![task, session],
        |r| r.get::<_, bool>(0),
    )
}

fn identity(item: &InboxItem) -> (&str, &str) {
    (
        item.source["module"].as_str().unwrap_or_default(),
        item.source["work_key"].as_str().unwrap_or_default(),
    )
}

pub(crate) fn current(conn: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    let (module, key) = identity(item);
    conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM awaited_work
          WHERE module_id = ?1 AND work_key = ?2 AND notice_inbox_id = ?3
             AND (handed_progress_seq IS NOT NULL OR ({PENDING_RESULT})))"
        ),
        params![module, key, item.item_id],
        |r| r.get(0),
    )
}

/// A wake with a module's display pointer must not be bundled with other notices.
pub(crate) fn has_notice_record(item: &InboxItem) -> bool {
    item.family == AWAITED_WORK_RESULT
        && item
            .notice
            .data
            .as_ref()
            .is_some_and(|data| data.contains_key("notice_record"))
}

/// Preserve inbox custody while a task is temporarily stopped. A result can
/// start an idle turn only while the task itself is still running.
pub(crate) fn worker_ended(conn: &Connection, task: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id = ?1
              AND finalized_at IS NULL AND COALESCE(task_state, status_snapshot) <> 'cancelled')",
        [task],
        |r| r.get(0),
    )
}

pub(crate) fn can_send(
    conn: &Connection,
    item: &InboxItem,
    address: &serde_json::Value,
) -> rusqlite::Result<bool> {
    if !current(conn, item)? {
        return Ok(false);
    }
    match &item.target {
        InboxTarget::Worker(task) => {
            worker_session_matches(conn, task, crate::address_value_session(address).as_deref())
        }
        InboxTarget::Head(_) => Ok(true),
    }
}

pub(crate) fn landed(conn: &Connection, item: &InboxItem, now: i64) -> rusqlite::Result<()> {
    if item.family != AWAITED_WORK_RESULT || !current(conn, item)? {
        return Ok(());
    }
    let (module, key) = identity(item);
    conn.execute(
        "UPDATE awaited_work SET notice_inbox_id = NULL,
             delivered_at_ms = CASE WHEN handed_progress_seq IS NULL THEN ?4 ELSE delivered_at_ms END,
             handed_progress_seq = NULL, handed_progress_text = NULL,
              handed_progress_notice_record_writer = NULL, handed_progress_notice_record_id = NULL,
              handed_progress_card_id = NULL
         WHERE module_id = ?1 AND work_key = ?2 AND notice_inbox_id = ?3",
        params![module, key, item.item_id, now],
    )?;
    Ok(())
}

pub(crate) fn undeliverable(conn: &Connection, item: &InboxItem, now: i64) -> rusqlite::Result<()> {
    if item.family != AWAITED_WORK_RESULT || !current(conn, item)? {
        return Ok(());
    }
    let (module, key) = identity(item);
    conn.execute(
        "UPDATE awaited_work SET notice_inbox_id=NULL,
             result_dropped_at_ms=CASE WHEN handed_progress_seq IS NULL THEN ?4 ELSE result_dropped_at_ms END,
             handed_progress_seq=NULL, handed_progress_text=NULL,
              handed_progress_notice_record_writer=NULL, handed_progress_notice_record_id=NULL,
              handed_progress_card_id=NULL
         WHERE module_id=?1 AND work_key=?2 AND notice_inbox_id=?3",
        params![module, key, item.item_id, now],
    )?;
    Ok(())
}
