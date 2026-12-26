//! Owner pauses are independent of task outcomes: a stopped run can still own a
//! live task and a delivered task can remain reviewable while its worker is held.

use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension};

pub(crate) mod operator_notice;

// Publishing a held worker answer to the late-results feed sets consumed_at and
// clears claimed_at, but leaves delivered_at unset. Don't repeat that answer on
// resume. A legacy delivery claim sets both consumed_at and claimed_at before
// delivery, so it doesn't remove the answer from this list.
pub(crate) const PAUSED_TASK_ANSWER_IDS_SQL: &str = "SELECT request_id FROM ask_requests
    WHERE task_id=?1 AND recipient_kind='parent_session' AND answered_at IS NOT NULL
      AND delivered_at IS NULL AND (consumed_at IS NULL OR claimed_at IS NOT NULL)
      AND canceled_at IS NULL
    ORDER BY answered_at,request_id";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskPause {
    pub background_task_id: String,
    pub paused_by: String,
    pub paused_at: i64,
    pub reason: String,
    pub stop_run_id: Option<String>,
    pub resumed_at: Option<i64>,
    pub resume_prompt: Option<String>,
    pub resume_send_id: Option<String>,
    pub resume_ask_ids_json: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub operator_paused: bool,
    #[serde(skip)]
    pub operator_resuming: bool,
}

impl TaskPause {
    pub fn annotation(&self) -> String {
        let time = chrono::DateTime::from_timestamp_millis(self.paused_at)
            .map(|time| time.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_else(|| self.paused_at.to_string());
        if self.operator_paused {
            format!("paused by the user at {time}; resume it only if they ask you to")
        } else {
            format!("paused by {} at {time}: {}", self.paused_by, self.reason)
        }
    }
}

/// The effect types an open owner pause keeps from being sent or reconciled. The
/// worker-pause service's `pause_blocks_intent` and the health backlog's pause hold
/// ([`pause_held_intent_clause`]) both read this list, so the reconciler and health
/// always agree on which rows a pause holds.
pub const PAUSE_BLOCKED_EFFECT_TYPES: [&str; 5] = [
    "create_session",
    "prompt_session",
    "abort_session",
    "notify_parent",
    "renudge_parent",
];

/// SQL over an `effect_intent` row that is true while an open owner pause holds it:
/// the same rule as `pause_blocks_intent` and as `is_task_paused` /
/// `is_task_session_paused`. The intent's own task is paused, or (for a prompt) the
/// unfinalized task bound to its target session is. Such a row waits on its owner's
/// resume, which has its own reminders, so it is not a delivery backlog.
pub(crate) fn pause_held_intent_clause() -> String {
    let types = PAUSE_BLOCKED_EFFECT_TYPES
        .iter()
        .map(|kind| format!("'{kind}'"))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "(effect_intent.effect_type IN ({types}) AND ( \
        (effect_intent.task_id IS NOT NULL AND EXISTS(SELECT 1 FROM manager_task_pause pause_hold \
            JOIN manager_task pause_task ON pause_task.background_task_id=pause_hold.background_task_id \
            WHERE pause_hold.background_task_id=effect_intent.task_id \
            AND pause_hold.resumed_at IS NULL AND pause_task.finalized_at IS NULL)) \
        OR (effect_intent.effect_type='prompt_session' AND effect_intent.target_session IS NOT NULL \
            AND EXISTS(SELECT 1 FROM manager_task_pause pause_hold \
            WHERE pause_hold.background_task_id=(SELECT background_task_id FROM manager_task \
                WHERE session_id=effect_intent.target_session AND finalized_at IS NULL) \
            AND pause_hold.resumed_at IS NULL))))"
    )
}

const PAUSED_TASKS_FOR_PARENT_SQL: &str =
    "SELECT p.background_task_id,p.paused_by,p.paused_at,p.reason,p.stop_run_id,
            p.resumed_at,p.resume_prompt,p.resume_send_id,p.resume_ask_ids_json,
            COALESCE(p.operator_paused,0),COALESCE(p.operator_resuming,0)
     FROM manager_task_pause p INDEXED BY manager_task_pause_active_idx
     CROSS JOIN manager_task t ON t.background_task_id=p.background_task_id
     WHERE p.resumed_at IS NULL AND t.finalized_at IS NULL AND t.parent_session_id=?1
     ORDER BY t.time_created,t.rowid";

pub(crate) const TASK_PAUSED_TOTAL_SQL: &str =
    "SELECT COALESCE(SUM(MAX(0, MIN(COALESCE((
        SELECT ended.created_at FROM manager_task_pause_event ended
        WHERE ended.background_task_id=paused.background_task_id AND ended.seq>paused.seq
        ORDER BY ended.seq LIMIT 1), ?2), COALESCE(t.finalized_at, 9223372036854775807))-paused.created_at)),0)
     FROM manager_task_pause_event paused
     JOIN manager_task t ON t.background_task_id=paused.background_task_id
     WHERE paused.background_task_id=?1 AND paused.kind='paused'";

/// Who keeps an open hold in place. Core ends an automatic hold by itself once a
/// model account is free; an explicit one ends only when someone resumes the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskHold {
    /// `paused_at` tells this hold apart from an earlier or later one.
    Automatic {
        paused_at: i64,
    },
    Explicit,
}

fn open_hold(conn: &rusqlite::Connection, id: &str) -> rusqlite::Result<Option<TaskHold>> {
    conn.query_row(
        "SELECT p.paused_at, CASE WHEN json_valid(t.progress_json)
             THEN json_extract(t.progress_json,'$.masonAccountPauseAt') END IS p.paused_at
         FROM manager_task_pause p JOIN manager_task t USING(background_task_id)
         WHERE p.background_task_id=?1 AND p.resumed_at IS NULL AND t.finalized_at IS NULL",
        [id],
        |row| {
            let paused_at = row.get(0)?;
            Ok(if row.get(1)? {
                TaskHold::Automatic { paused_at }
            } else {
                TaskHold::Explicit
            })
        },
    )
    .optional()
}

enum TaskPauseSource<'a> {
    Owner,
    Account(&'a str),
    Campaign(&'a str),
    Operator(Option<&'a str>),
}

impl AlfonsoCoreStore {
    /// Board annotations need only active pauses. Starting from pauses avoids
    /// reading and decoding every historical child's launch payload.
    pub fn paused_tasks_for_parent(&self, parent: &str) -> Result<Vec<TaskPause>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(PAUSED_TASKS_FOR_PARENT_SQL)?
                .query_map([parent], |row| {
                    Ok(TaskPause {
                        background_task_id: row.get(0)?,
                        paused_by: row.get(1)?,
                        paused_at: row.get(2)?,
                        reason: row.get(3)?,
                        stop_run_id: row.get(4)?,
                        resumed_at: row.get(5)?,
                        resume_prompt: row.get(6)?,
                        resume_send_id: row.get(7)?,
                        resume_ask_ids_json: row.get(8)?,
                        operator_paused: row.get(9)?,
                        operator_resuming: row.get(10)?,
                    })
                })?
                .collect()
        })
    }

    pub fn get_task_pause(&self, id: &str) -> Result<Option<TaskPause>, CoreStoreError> {
        #[cfg(feature = "test-support")]
        self.task_pause_read_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.with_read(|conn| conn.query_row(
            "SELECT p.background_task_id,p.paused_by,p.paused_at,p.reason,p.stop_run_id,COALESCE(p.resumed_at,t.finalized_at),p.resume_prompt,p.resume_send_id,p.resume_ask_ids_json,COALESCE(p.operator_paused,0),COALESCE(p.operator_resuming,0)
             FROM manager_task_pause p JOIN manager_task t ON t.background_task_id=p.background_task_id WHERE p.background_task_id=?1",
            params![id], |row| Ok(TaskPause {
                background_task_id: row.get(0)?, paused_by: row.get(1)?, paused_at: row.get(2)?, reason: row.get(3)?,
                stop_run_id: row.get(4)?, resumed_at: row.get(5)?, resume_prompt: row.get(6)?, resume_send_id: row.get(7)?, resume_ask_ids_json: row.get(8)?,
                operator_paused: row.get(9)?, operator_resuming: row.get(10)?,
            }),
        ).optional())
    }

    pub fn active_task_pauses_for_ids(
        &self,
        ids: &[String],
    ) -> Result<std::collections::BTreeMap<String, i64>, CoreStoreError> {
        #[cfg(feature = "test-support")]
        self.task_pause_read_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ids = serde_json::to_string(ids).expect("task IDs serialize");
        self.with_read(|conn| {
            conn.prepare(
                "SELECT p.background_task_id,p.paused_at FROM manager_task_pause p
                 JOIN manager_task t ON t.background_task_id=p.background_task_id
                 WHERE p.background_task_id IN (SELECT value FROM json_each(?1))
                   AND p.resumed_at IS NULL AND t.finalized_at IS NULL",
            )?
            .query_map([ids], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
    }

    pub fn is_task_paused(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            // The unary plus prevents SQLite from expiring the cached join plan.
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM manager_task_pause p
             JOIN manager_task t ON t.background_task_id=p.background_task_id
             WHERE p.background_task_id=+?1 AND p.resumed_at IS NULL AND t.finalized_at IS NULL)",
            )?
            .query_row(params![id], |row| row.get(0))
        })
    }

    /// The open hold on a worker, if there is one.
    pub fn task_hold(&self, id: &str) -> Result<Option<TaskHold>, CoreStoreError> {
        self.with_read(|conn| open_hold(conn, id))
    }

    pub fn paused_task_ids(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_conn(|conn| conn.prepare("SELECT p.background_task_id FROM manager_task_pause p JOIN manager_task t ON t.background_task_id=p.background_task_id WHERE p.resumed_at IS NULL AND t.finalized_at IS NULL ORDER BY p.paused_at,p.background_task_id")?
            .query_map([], |row| row.get(0))?.collect())
    }

    /// Hold a worker until its head or the person resumes it. An open automatic
    /// hold becomes this one in the same write: core no longer ends it by itself,
    /// and the messages waiting for the worker stay with it. Returns false when
    /// nothing changed, for example because an explicit hold is already open.
    pub fn record_task_pause(
        &self,
        id: &str,
        head: &str,
        reason: &str,
        run: Option<&str>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.record_task_pause_inner(id, head, reason, run, now, TaskPauseSource::Owner)
    }

    /// Runner stop preparation can outlast the campaign. Check its liveness
    /// in the same write that records the inherited worker hold.
    pub fn record_campaign_task_pause(
        &self,
        id: &str,
        head: &str,
        reason: &str,
        run: Option<&str>,
        now: i64,
        campaign_id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.record_task_pause_inner(
            id,
            head,
            reason,
            run,
            now,
            TaskPauseSource::Campaign(campaign_id),
        )
    }

    pub fn record_task_account_pause(
        &self,
        id: &str,
        head: &str,
        reason: &str,
        cause: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.record_task_pause_inner(id, head, reason, None, now, TaskPauseSource::Account(cause))
    }

    pub fn record_operator_task_pause(
        &self,
        id: &str,
        head: &str,
        reason: &str,
        run: Option<&str>,
        now: i64,
        campaign_id: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        self.record_task_pause_inner(
            id,
            head,
            reason,
            run,
            now,
            TaskPauseSource::Operator(campaign_id),
        )
    }

    fn record_task_pause_inner(
        &self,
        id: &str,
        head: &str,
        reason: &str,
        run: Option<&str>,
        now: i64,
        source: TaskPauseSource<'_>,
    ) -> Result<bool, CoreStoreError> {
        let (account_cause, campaign_id, operator) = match source {
            TaskPauseSource::Owner => (None, None, None),
            TaskPauseSource::Account(cause) => (Some(cause), None, None),
            TaskPauseSource::Campaign(id) => (None, Some(id), None),
            TaskPauseSource::Operator(id) => (None, id, Some(true)),
        };
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            // A refused automatic probe continues the same outage's reminder
            // clock. An owner resume or a different cause starts a new episode.
            let previous: Option<(i64, Option<i64>, Option<String>, Option<String>, Option<i64>)> = if account_cause.is_some() { tx.query_row(
                "SELECT p.paused_at,p.resumed_at,p.resume_send_id,
                 json_extract(t.progress_json,'$.masonAccountPauseCause'),
                 p.reminder_since
                 FROM manager_task_pause p JOIN manager_task t USING(background_task_id)
                 WHERE p.background_task_id=?1", [id],
                |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)),
            ).optional()? } else { None };
            let continuing = previous.as_ref().filter(|(_, resumed, send, cause, _)| {
                account_cause.is_some() && account_cause == cause.as_deref()
                    && resumed.is_some()
                    && send.as_deref().is_some_and(|send| send.starts_with("account-reprobe-"))
            });
            // Someone's decision to stop the worker outranks core's own wait for an
            // account, which would otherwise end the hold without them.
            let converting = account_cause.is_none()
                && matches!(open_hold(&tx, id)?, Some(TaskHold::Automatic { .. }));
            let reminder_since = continuing.map_or(now, |(paused, _, _, _, since)| since.unwrap_or(*paused));
            let changed = tx.execute(
                "INSERT INTO manager_task_pause (background_task_id,paused_by,paused_at,reason,stop_run_id,reminder_since,operator_paused)
                 SELECT ?1,?2,?3,?4,?5,?7,?9 WHERE EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1 AND parent_session_id=?2 AND finalized_at IS NULL AND COALESCE(task_state,status_snapshot) IN ('running','completed'))
                  AND (?8 IS NULL OR EXISTS (
                      SELECT 1 FROM consult WHERE consult_id=?8 AND consult_kind='spec'
                        AND phase NOT IN ('done','failed','superseded')
                  ))
                  AND NOT EXISTS (
                     SELECT 1 FROM work_item_executions x
                     WHERE x.background_task_id=?1 AND x.adoption_state IS NULL
                     AND (x.terminal_state IS NOT NULL OR EXISTS (
                         SELECT 1 FROM work_item_executions newer
                         WHERE newer.work_item_id=x.work_item_id AND newer.adoption_state IS NULL
                         AND newer.created_at>x.created_at
                     ))
                 )
                 ON CONFLICT(background_task_id) DO UPDATE SET
                 paused_by=excluded.paused_by,paused_at=excluded.paused_at,reason=excluded.reason,stop_run_id=excluded.stop_run_id,
                 resumed_at=NULL,
                 -- A continuation prepared during the automatic hold can carry the head's
                 -- words, and its send may already be on record, so the next resume reuses it.
                 resume_prompt=CASE WHEN ?10 THEN manager_task_pause.resume_prompt END,
                 resume_send_id=CASE WHEN ?10 THEN manager_task_pause.resume_send_id END,
                 resume_ask_ids_json=CASE WHEN ?10 THEN manager_task_pause.resume_ask_ids_json ELSE '[]' END,
                 operator_paused=excluded.operator_paused,operator_resuming=NULL,
                 reminder_since=excluded.reminder_since,
                 last_reminded_at=CASE WHEN ?6 THEN manager_task_pause.last_reminded_at ELSE NULL END
                 WHERE manager_task_pause.resumed_at IS NOT NULL OR ?10",
                 params![id,head,now,reason,run,continuing.is_some(),reminder_since,campaign_id,operator,converting],
            )?;
            if changed > 0 {
                if let Some(cause) = account_cause {
                    tx.execute("UPDATE manager_task SET progress_json=json_set(COALESCE(progress_json,'{}'),
                        '$.masonAccountPauseAt',?2,'$.masonAccountPauseCause',?3),
                        row_version=row_version+1,time_updated=?2 WHERE background_task_id=?1",
                        params![id,now,cause])?;
                } else {
                    // An explicit hold must never inherit automatic ownership, nor a
                    // resume that was queued during the automatic hold.
                    tx.execute("UPDATE manager_task SET progress_json=json_remove(progress_json,
                        '$.masonAccountPauseAt','$.masonAccountPauseCause',
                        '$.ownerPauseStoppedAt','$.ownerResumeQueuedAt'),row_version=row_version+1
                        WHERE background_task_id=?1 AND json_valid(progress_json)
                        AND json_type(progress_json,'$.masonAccountPauseAt') IS NOT NULL", [id])?;
                }
                if !converting {
                    tx.execute("DELETE FROM manager_task_pause_message WHERE background_task_id=?1", params![id])?;
                }
                tx.execute("INSERT INTO manager_task_pause_event(background_task_id,kind,head,reason,created_at) VALUES (?1,'paused',?2,?3,?4)", params![id,head,reason,now])?;
                if operator == Some(true) {
                    operator_notice::post(&tx, id, "paused", now)?;
                }
            }
            tx.commit_input()?;
            Ok(changed > 0)
        })
    }

    /// Make way for the model change `effect_id`: end the automatic hold opened at
    /// `known`, which is all that the change was planned over. Returns true when no hold
    /// is left. Someone who paused the worker since then wants it stopped, so an explicit
    /// hold stays and the change is given up in the same write; the choice of model goes
    /// too, so that a later retry of the work makes its own. An automatic hold that was
    /// opened since only means that the caller has to look again.
    pub fn end_account_hold_for_model_move(
        &self,
        effect_id: &str,
        id: &str,
        known: Option<i64>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            match open_hold(&tx, id)? {
                None => return Ok(true),
                Some(TaskHold::Automatic { paused_at }) => {
                    if Some(paused_at) != known {
                        return Ok(false);
                    }
                    end_task_pause_conn(&tx, id, "resumed", now)?;
                }
                Some(TaskHold::Explicit) => {
                    tx.execute(
                        "UPDATE effect_intent SET status='superseded',terminal_reason='worker_paused',
                         payload_json=json_remove(payload_json,'$.selected'),
                         settled_at=?2,next_reconcile_at=NULL,hold_reason=NULL,hold_recheck_at=NULL
                         WHERE effect_id=?1 AND effect_type='quota_model_move'
                         AND status IN ('sent_pending','outcome_unknown')",
                        params![effect_id, now],
                    )?;
                    tx.commit_input()?;
                    return Ok(false);
                }
            }
            tx.commit_input()?;
            Ok(true)
        })
    }

    /// Reopen only an automatic account pause, making its existing admission
    /// requests due in the same commit. Provider reset evidence stays intact.
    pub fn reprobe_task_account_pause(
        &self,
        id: &str,
        paused_at: i64,
        expected_row_version: i64,
        progress_json: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.reopen_task_account_pause(
            id,
            paused_at,
            expected_row_version,
            progress_json,
            now,
            true,
        )
    }

    pub fn release_obsolete_task_account_pause(
        &self,
        id: &str,
        paused_at: i64,
        expected_row_version: i64,
        progress_json: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.retire_obsolete_task_account_wait(
            id,
            Some(paused_at),
            expected_row_version,
            progress_json,
            &[],
            now,
        )
    }

    /// The task snapshot proves which account requests are obsolete. Commit
    /// their retirement with the progress cleanup and any automatic hold release.
    pub fn retire_obsolete_task_account_wait(
        &self,
        id: &str,
        paused_at: Option<i64>,
        expected_row_version: i64,
        progress_json: &str,
        effect_ids: &[String],
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute("UPDATE manager_task SET progress_json=?4,row_version=row_version+1,time_updated=?5
                WHERE background_task_id=?1 AND row_version=?3 AND finalized_at IS NULL
                AND (?2 IS NULL OR (json_extract(progress_json,'$.masonAccountPauseAt')=?2
                AND EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND paused_at=?2 AND resumed_at IS NULL)))",
                params![id,paused_at,expected_row_version,progress_json,now])?;
            if changed == 0 { return Ok(false); }
            for effect_id in effect_ids {
                tx.execute("UPDATE effect_intent SET status='superseded',settled_at=?3,
                    next_reconcile_at=NULL,hold_reason=NULL,hold_recheck_at=NULL
                    WHERE effect_id=?1 AND task_id=?2 AND status IN ('sent_pending','outcome_unknown')",
                    params![effect_id,id,now])?;
            }
            if paused_at.is_some() {
                tx.execute("UPDATE manager_task_pause SET resume_send_id=?2 WHERE background_task_id=?1",
                    params![id,format!("account-reprobe-{id}-{now}")])?;
                end_task_pause_conn(&tx, id, "resumed", now)?;
            }
            tx.commit()?;
            Ok(true)
        })
    }

    fn reopen_task_account_pause(
        &self,
        id: &str,
        paused_at: i64,
        expected_row_version: i64,
        progress_json: &str,
        now: i64,
        retry_admission: bool,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute("UPDATE manager_task SET progress_json=?4,row_version=row_version+1,time_updated=?5
                WHERE background_task_id=?1 AND row_version=?3 AND finalized_at IS NULL
                AND json_extract(progress_json,'$.masonAccountPauseAt')=?2
                AND EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND paused_at=?2 AND resumed_at IS NULL)",
                params![id,paused_at,expected_row_version,progress_json,now])?;
            if changed == 0 { return Ok(false); }
            if retry_admission {
                tx.execute("UPDATE effect_intent SET next_reconcile_at=MIN(COALESCE(next_reconcile_at,?2),?2),
                hold_recheck_at=MIN(COALESCE(hold_recheck_at,?2),?2),
                error_json=json_set(error_json,'$.routingWait.retry_at',MIN(json_extract(error_json,'$.routingWait.retry_at'),?2))
                WHERE task_id=?1 AND status IN ('sent_pending','outcome_unknown') AND json_valid(error_json)
                AND json_extract(error_json,'$.routingWait.deadline')=?3",
                params![id,now,i64::MAX])?;
            }
            tx.execute("UPDATE manager_task_pause SET resume_send_id=?2 WHERE background_task_id=?1",
                params![id,format!("account-reprobe-{id}-{now}")])?;
            end_task_pause_conn(&tx, id, "resumed", now)?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn queue_paused_task_message(
        &self,
        id: &str,
        key: &str,
        body: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let queued = tx.execute(
                "INSERT OR IGNORE INTO manager_task_pause_message(background_task_id,message_key,body,created_at)
                 SELECT ?1,?2,?3,?4 WHERE EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL AND resume_send_id IS NULL)",
                params![id,key,body,now],
            )? > 0;
            if queued {
                crate::worker_prompt::accept_draft(&tx, id, key)?;
            }
            tx.commit()?;
            Ok(queued)
        })
    }

    pub fn paused_task_messages(&self, id: &str) -> Result<Vec<String>, CoreStoreError> {
        self.paused_task_message_records(id)
            .map(|messages| messages.into_iter().map(|(_, body)| body).collect())
    }

    pub fn paused_task_message_records(
        &self,
        id: &str,
    ) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.with_conn(|conn| conn.prepare(
            "SELECT message_key,body FROM manager_task_pause_message WHERE background_task_id=?1 ORDER BY created_at,message_key",
        )?.query_map(params![id], |row| Ok((row.get(0)?, row.get(1)?)))?.collect())
    }

    pub fn paused_task_answer_ids(&self, id: &str) -> Result<Vec<String>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.prepare(PAUSED_TASK_ANSWER_IDS_SQL)?
                .query_map(params![id], |row| row.get(0))?
                .collect()
        })
    }

    pub fn prepare_task_resume(
        &self,
        id: &str,
        prompt: &str,
        send_id: &str,
        ask_ids_json: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute("UPDATE manager_task_pause SET resume_prompt=?2,resume_send_id=?3,resume_ask_ids_json=?4 WHERE background_task_id=?1 AND resumed_at IS NULL AND resume_prompt IS NULL", params![id,prompt,send_id,ask_ids_json])?;
            Ok(())
        })
    }

    pub fn begin_task_resume(&self, id: &str, send_id: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute("UPDATE manager_task_pause SET resume_send_id=COALESCE(resume_send_id,?2) WHERE background_task_id=?1 AND resumed_at IS NULL", params![id,send_id])?;
            Ok(())
        })
    }

    /// A terminal refusal proves the prior prompt did not take effect. Keep the
    /// prepared turn, but let a later explicit resume attempt use a fresh send identity.
    pub fn renew_refused_task_resume(
        &self,
        id: &str,
        previous_send_id: &str,
        send_id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.renew_refused_task_resume_inner(id, previous_send_id, send_id, None, 0)
    }

    /// Move a refused resume's send identity and saved run data together. The
    /// run data links earlier instructions to the resume that carries them;
    /// a restart must not leave those links pointing at the refused identity.
    pub fn renew_refused_task_resume_with_run(
        &self,
        id: &str,
        previous_send_id: &str,
        send_id: &str,
        run_json: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.renew_refused_task_resume_inner(id, previous_send_id, send_id, Some(run_json), now)
    }

    fn renew_refused_task_resume_inner(
        &self,
        id: &str,
        previous_send_id: &str,
        send_id: &str,
        run_json: Option<&str>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute(
                "UPDATE manager_task_pause SET resume_send_id=?3,operator_resuming=NULL
                 WHERE background_task_id=?1 AND resumed_at IS NULL AND resume_send_id=?2
                   AND EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?2
                     AND task_id=?1 AND effect_type='prompt_session' AND status='terminal')",
                params![id, previous_send_id, send_id],
            )?;
            if changed == 1 {
                if let Some(run_json) = run_json {
                    if tx.execute("UPDATE manager_task SET row_version=row_version+1 WHERE background_task_id=?1 AND finalized_at IS NULL",
                        params![id])? != 1 {
                        return Ok(false);
                    }
                    crate::task_run_heartbeat::replace_run_in_transaction(&tx, id, run_json, now)?;
                }
            }
            tx.commit()?;
            Ok(changed == 1)
        })
    }

    pub fn complete_task_resume(&self, id: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            // The run-start bus event can confirm admission before the send
            // reply. Retiring the same resume again must remain idempotent.
            let resume: Option<(String, bool)> = tx.query_row("SELECT resume_ask_ids_json,COALESCE(operator_resuming,0) FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL", params![id], |row| Ok((row.get(0)?,row.get(1)?))).optional()?;
            let Some((raw, operator)) = resume else { return Ok(()); };
            let asks: Vec<String> = serde_json::from_str(&raw).map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            for ask in asks {
                tx.execute("UPDATE ask_requests SET consumed_at=COALESCE(consumed_at,?3),claimed_at=?3,delivered_at=?3,resolution_at=?3,resolution='answered_delivered' WHERE request_id=?1 AND task_id=?2 AND answered_at IS NOT NULL AND canceled_at IS NULL AND (purpose IS NULL OR purpose<>'campaign_approval')", params![ask,id,now])?;
                // The resume turn carried this answer, so its inbox item, held
                // while the worker was paused, is retired instead of sent again.
                tx.execute("UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?2
                    WHERE family='parent_answer_to_worker' AND json_extract(source_json,'$.key')=?1 AND state='pending'", params![ask,now])?;
            }
            end_task_pause_conn(&tx, id, "resumed", now)?;
            if operator {
                operator_notice::post(&tx, id, "resumed", now)?;
            }
            crate::attribution::jobs::owner_resume(&tx, crate::attribution::JobKind::Worker, id, now)?;
            tx.commit_input()?;
            Ok(())
        })
    }

    /// Record pause-related slot bookkeeping without changing task state or
    /// accepting worker-progress updates, which remain frozen during a pause.
    pub fn record_paused_slot_release(
        &self,
        id: &str,
        resume_requested: bool,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.record_paused_slot_release_inner(id, resume_requested, false, now)
    }

    pub fn record_operator_resume_requested(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.record_paused_slot_release_inner(id, true, true, now)
    }

    fn record_paused_slot_release_inner(
        &self,
        id: &str,
        resume_requested: bool,
        operator: bool,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_board_input(|conn| {
            let explicit: Option<bool> = conn.query_row("UPDATE manager_task SET progress_json =
                CASE WHEN ?2 THEN json_set(
                    CASE WHEN json_valid(progress_json) THEN progress_json ELSE '{}' END,
                    '$.ownerPauseStoppedAt', (SELECT paused_at FROM manager_task_pause WHERE background_task_id=?1),
                    '$.ownerResumeQueuedAt', COALESCE(CASE WHEN json_valid(progress_json) THEN json_extract(progress_json, '$.ownerResumeQueuedAt') END, ?3))
                ELSE json_set(CASE WHEN json_valid(progress_json) THEN progress_json ELSE '{}' END,
                    '$.ownerPauseStoppedAt', (SELECT paused_at FROM manager_task_pause WHERE background_task_id=?1)) END,
                row_version=row_version+1, time_updated=?3
                 WHERE background_task_id=?1 AND EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL)
                 RETURNING COALESCE(task_state,status_snapshot)='running' AND json_type(progress_json,'$.masonAccountPauseAt') IS NULL",
                params![id,resume_requested,now], |row| row.get(0)).optional()?;
            if explicit.is_some() && operator {
                conn.execute("UPDATE manager_task_pause SET operator_resuming=1 WHERE background_task_id=?1 AND resumed_at IS NULL", [id])?;
            }
            if explicit == Some(true) {
                crate::attribution::jobs::owner_stop(conn, crate::attribution::JobKind::Worker, id, now)?;
            }
            Ok(explicit.is_some())
        })
    }

    pub fn end_task_pause(&self, id: &str, kind: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            end_task_pause_conn(&tx, id, kind, now)?;
            tx.commit()?;
            Ok(())
        })
    }

    pub fn task_pause_events(&self, id: &str) -> Result<Vec<serde_json::Value>, CoreStoreError> {
        self.with_conn(|conn| conn.prepare("SELECT kind,head,reason,created_at FROM manager_task_pause_event WHERE background_task_id=?1 ORDER BY seq")?
            .query_map(params![id], |row| Ok(serde_json::json!({"kind":row.get::<_,String>(0)?,"head":row.get::<_,String>(1)?,"reason":row.get::<_,String>(2)?,"at":row.get::<_,i64>(3)?})))?.collect())
    }

    /// Claim the completed outcome and retire obsolete messages together. A
    /// failed claim leaves both the owner hold and every queued message intact.
    pub fn claim_owner_paused_completion(
        &self,
        id: &str,
        update: &prefrontal_core::manager::TaskStateUpdate,
        version: i64,
        watermark: i64,
        paused_at: i64,
        run_json: &str,
        now: i64,
    ) -> Result<prefrontal_core::manager::TaskCasOutcome, CoreStoreError> {
        use prefrontal_core::manager::TaskCasOutcome;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let hold = crate::awaited_work::holds::completion_hold_sql("?1", "?8");
            let changed = tx.execute(&format!("UPDATE manager_task SET task_state=?2,status_snapshot=?3,
                completed_at=COALESCE(?4,completed_at),row_version=row_version+1,time_updated=?5
                WHERE background_task_id=?1 AND row_version=?6 AND task_state IN ('running','starting')
                AND finalized_at IS NULL AND NOT {hold}
                AND EXISTS(SELECT 1 FROM manager_task_pause p WHERE p.background_task_id=?1 AND p.resumed_at IS NULL AND p.paused_at=?7)
                -- The run completed, so only an unanswered held ask still blocks: an answer
                -- waiting for the runner's acknowledgement has no call left to reach.
                AND NOT EXISTS(SELECT 1 FROM held_worker_ask h WHERE h.task_id=?1 AND h.state='held')
                AND NOT EXISTS(SELECT 1 FROM ask_requests a WHERE a.task_id=?1 AND blocking=1 AND recipient_kind='parent_session'
                    AND ((answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL)
                        OR MAX(COALESCE(answered_at,0),COALESCE(canceled_at,0),COALESCE(auto_proceeded_at,0))>=?8))"),
                params![id,update.task_state,update.status_snapshot,update.completed_at,now,version,paused_at,watermark])?;
            if changed != 1 { return Ok(TaskCasOutcome::Lost); }
            if update.task_state.as_deref() == Some("completed") {
                crate::manager::delivery_backfill::refresh_candidate(&tx, id)?;
            }
            crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, id, now)?;
            crate::task_run_heartbeat::replace_run_in_transaction(&tx, id, run_json, now)?;
            end_task_pause_conn(&tx, id, "completed_on_resume", now)?;
            crate::manager::attempt_finalization::finish_closed_attempt_tx(&tx, id, now)?;
            tx.commit_input()?;
            Ok(TaskCasOutcome::Applied { row_version:version+1 })
        })
    }

    /// Sum every owner-pause episode, capped at finalization for legacy open pauses.
    pub fn task_paused_total_ms(&self, id: &str, now: i64) -> Result<i64, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(TASK_PAUSED_TOTAL_SQL, params![id, now], |row| row.get(0))
        })
    }
}

fn end_task_pause_conn(
    conn: &rusqlite::Connection,
    id: &str,
    kind: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO manager_task_pause_event(background_task_id,kind,head,reason,created_at) SELECT background_task_id,?2,paused_by,reason,?3 FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL", params![id,kind,now])?;
    Ok(())
}

#[cfg(test)]
mod answer_tests;
#[cfg(test)]
mod retirement_tests;

#[cfg(test)]
mod tests {
    use prefrontal_core::manager::store::{TaskCasOutcome, TaskStateUpdate};
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};

    fn paused_completed_task() -> (crate::ScratchDir, crate::AlfonsoCoreStore) {
        let scratch = crate::ScratchDir::new("finalized-owner-pause");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "finalized-owner-pause",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_finalized_pause".into(),
                    parent_session_id: Some("head".into()),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store.with_conn(|c| c.execute("UPDATE manager_task SET session_id='finalized-session' WHERE background_task_id='bg_finalized_pause'", [])).unwrap();
        assert!(store
            .record_task_pause("bg_finalized_pause", "head", "review", None, 2)
            .unwrap());
        (scratch, store)
    }

    #[test]
    fn resume_identity_renewal_requires_the_current_terminal_prompt() {
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::{IntentOutcome, RecordIntentInput};

        for outcome in [
            None,
            Some(IntentOutcome::OutcomeUnknown),
            Some(IntentOutcome::WaitingOnRun {
                run_id: "live-run".into(),
            }),
            Some(IntentOutcome::Completed {
                result_json: "{}".into(),
            }),
            Some(IntentOutcome::Terminal {
                error_code: Some("invalid_params".into()),
                error_json: None,
            }),
        ] {
            for with_carrier in [false, true] {
                let (_scratch, store) = paused_completed_task();
                let id = "bg_finalized_pause";
                store
                    .prepare_task_resume(id, "retained owner prompt", "first-resume", "[]")
                    .unwrap();
                store
                    .record_intent(
                        &RecordIntentInput {
                            effect_id: "first-resume".into(),
                            task_id: Some(id.into()),
                            effect_type: "prompt_session".into(),
                            target_session: Some("finalized-session".into()),
                            owner_provider: "substrate:broca".into(),
                            intent_epoch: 1,
                            transport: None,
                            payload_json: "{}".into(),
                            reconcile_deadline: None,
                        },
                        3,
                    )
                    .unwrap();
                if let Some(outcome) = &outcome {
                    store.settle_intent("first-resume", 1, outcome, 4).unwrap();
                }
                let refused = matches!(outcome, Some(IntentOutcome::Terminal { .. }));
                let carrier = "{\"carrier\":\"second-resume\"}";
                assert_eq!(
                    if with_carrier {
                        store
                            .renew_refused_task_resume_with_run(
                                id,
                                "first-resume",
                                "second-resume",
                                carrier,
                                5,
                            )
                            .unwrap()
                    } else {
                        store
                            .renew_refused_task_resume(id, "first-resume", "second-resume")
                            .unwrap()
                    },
                    refused
                );
                assert_eq!(store.get_task(id).unwrap().unwrap().substrate_run_json.as_deref(),
                (with_carrier && refused).then_some(carrier),
                "the replacement identity and frozen carrier must commit together only after refusal");
                let pause = store.get_task_pause(id).unwrap().unwrap();
                assert_eq!(
                    pause.resume_send_id.as_deref(),
                    Some(if refused {
                        "second-resume"
                    } else {
                        "first-resume"
                    })
                );
                assert_eq!(
                    pause.resume_prompt.as_deref(),
                    Some("retained owner prompt")
                );
                assert!(pause.resumed_at.is_none());
                assert!(!store
                    .renew_refused_task_resume(id, "stale-resume", "third-resume")
                    .unwrap());
            }
        }
    }

    #[test]
    fn owner_resume_completion_is_idempotent_after_a_run_start_receipt() {
        let (_scratch, store) = paused_completed_task();
        store
            .prepare_task_resume("bg_finalized_pause", "continue", "resume-send", "[]")
            .unwrap();
        store.complete_task_resume("bg_finalized_pause", 3).unwrap();
        store.complete_task_resume("bg_finalized_pause", 4).unwrap();
        assert_eq!(
            store
                .get_task_pause("bg_finalized_pause")
                .unwrap()
                .unwrap()
                .resumed_at,
            Some(3)
        );
        assert_eq!(
            store.task_pause_events("bg_finalized_pause").unwrap().len(),
            2
        );
    }

    #[test]
    fn completed_owner_release_claim_retires_atomically_and_keeps_a_durable_report() {
        use prefrontal_core::manager::{TaskCasOutcome, TaskStateUpdate};
        let (_scratch, store) = paused_completed_task();
        let id = "bg_finalized_pause";
        store.with_conn(|conn| conn.execute("UPDATE manager_task SET task_state='running',status_snapshot='running' WHERE background_task_id=?1", [id])).unwrap();
        let before = "{\"held_sends\":[{\"effect_id\":\"notice\",\"payload\":{\"prompt\":\"keep until claimed\"}}]}";
        store
            .set_task_substrate_run_json(id, Some(before), 3)
            .unwrap();
        let task = store.get_task(id).unwrap().unwrap();
        let after = "{\"retired_sends\":[\"notice\"],\"owner_pause_retirement\":{\"pausedAt\":2,\"messages\":[{\"label\":\"keep until claimed\"}]},\"last_control_event_at\":99}";
        let update = TaskStateUpdate {
            task_state: Some("completing".into()),
            status_snapshot: Some("running".into()),
            completed_at: Some(4),
            ..Default::default()
        };
        assert_eq!(
            store
                .claim_owner_paused_completion(
                    id,
                    &update,
                    task.row_version + 1,
                    i64::MAX,
                    2,
                    after,
                    4
                )
                .unwrap(),
            TaskCasOutcome::Lost
        );
        assert!(store.is_task_paused(id).unwrap());
        assert!(store
            .get_task(id)
            .unwrap()
            .unwrap()
            .substrate_run_json
            .unwrap()
            .contains("keep until claimed"));
        assert!(
            !store
                .get_task(id)
                .unwrap()
                .unwrap()
                .substrate_run_json
                .unwrap()
                .contains("retired_sends"),
            "a failed claim must not retire a live worker's messages"
        );
        assert!(matches!(
            store
                .claim_owner_paused_completion(id, &update, task.row_version, i64::MAX, 2, after, 4)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert!(!store.is_task_paused(id).unwrap());
        let task = store.get_task(id).unwrap().unwrap();
        let state: serde_json::Value =
            serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            state["owner_pause_retirement"]["messages"][0]["label"],
            "keep until claimed"
        );
        assert_eq!(state["last_control_event_at"], 99);
        let structural: String = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT substrate_run_json FROM manager_task WHERE background_task_id=?1",
                    [id],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert!(
            !structural.contains("last_control_event_at"),
            "control transactions must use the observation writer, not raw hydrated JSON"
        );
    }

    #[test]
    fn resume_completion_does_not_restamp_a_pause_ended_by_another_cause() {
        use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
        let (_scratch, store) = paused_completed_task();
        let id = "bg_finalized_pause";
        let ask: RecordAskInput = serde_json::from_value(serde_json::json!({
            "requestID":"unconsumed-answer", "recipientKind":"parent_session", "askerSessionID":"finalized-session",
            "taskID":id,"parentSessionID":"head","question":"Which design?","blocking":true,"askedAt":2
        })).unwrap();
        AskStore::record(&store, &ask).unwrap();
        AskStore::persist_answer(&store, "unconsumed-answer", "new design", 3).unwrap();
        store
            .prepare_task_resume(id, "frozen resume", "old-resume", "[\"unconsumed-answer\"]")
            .unwrap();
        store.end_task_pause(id, "run_started", 3).unwrap();
        store.complete_task_resume(id, 4).unwrap();
        assert!(AskStore::get(&store, "unconsumed-answer").unwrap().unwrap().consumed_at.is_none(),
            "a late resume reply cannot claim it carried an answer after a different event ended the hold");
        assert_eq!(
            store.get_task_pause(id).unwrap().unwrap().resumed_at,
            Some(3)
        );
        assert_eq!(
            store.task_pause_events(id).unwrap().len(),
            2,
            "a delayed resume reply cannot rewrite another pause-ending event"
        );
    }

    #[test]
    fn finalization_closes_owner_pause_atomically_once() {
        let (_scratch, store) = paused_completed_task();
        store.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute("UPDATE manager_task SET finalized_at=10 WHERE background_task_id='bg_finalized_pause'", [])?;
            assert_eq!(tx.query_row("SELECT resumed_at FROM manager_task_pause WHERE background_task_id='bg_finalized_pause'", [], |row| row.get::<_, i64>(0))?, 10);
            tx.rollback()
        }).unwrap();
        assert!(store.is_task_paused("bg_finalized_pause").unwrap());
        assert_eq!(
            store.task_pause_events("bg_finalized_pause").unwrap().len(),
            1
        );
        assert!(store.mark_finalized("bg_finalized_pause", 10).unwrap());
        assert!(!store.mark_finalized("bg_finalized_pause", 20).unwrap());
        store.with_conn(|c| c.execute("UPDATE manager_task SET finalized_at=finalized_at WHERE background_task_id='bg_finalized_pause'", [])).unwrap();
        let pause = store.get_task_pause("bg_finalized_pause").unwrap().unwrap();
        assert_eq!(pause.resumed_at, Some(10));
        let events = store.task_pause_events("bg_finalized_pause").unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1]["kind"], "settled");
        assert_eq!(events[1]["at"], 10);
        assert_eq!(
            store
                .task_paused_total_ms("bg_finalized_pause", 100)
                .unwrap(),
            8
        );
    }

    #[test]
    fn parent_pause_annotations_match_history_without_reading_it_or_the_writer() {
        let scratch = crate::ScratchDir::new("parent-pause-projection");
        let store = std::sync::Arc::new(
            crate::open_migrated_for_tests(&crate::dev_descriptor(
                "parent-pause-projection",
                scratch.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        for (id, parent, created, pause) in [
            ("bg_first", "head", 10, true),
            ("bg_tied", "head", 10, true),
            ("bg_resumed", "head", 5, true),
            ("bg_other", "other", 0, true),
            ("bg_no_pause", "head", 1, false),
        ] {
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: id.into(),
                        parent_session_id: Some(parent.into()),
                        task_state: Some("running".into()),
                        status_snapshot: "running".into(),
                        ..Default::default()
                    },
                    created,
                )
                .unwrap();
            if pause {
                assert!(store.record_task_pause(id, parent, id, None, 100).unwrap());
            }
        }
        store.with_conn(|c| c.execute("UPDATE manager_task_pause SET resumed_at=200 WHERE background_task_id='bg_resumed'", [])).unwrap();
        let oracle = store
            .list_tasks_by_parent("head")
            .unwrap()
            .into_iter()
            .filter_map(|task| store.get_task_pause(&task.background_task_id).unwrap())
            .filter(|pause| pause.resumed_at.is_none())
            .collect::<Vec<_>>();
        assert_eq!(
            oracle
                .iter()
                .map(|p| p.background_task_id.as_str())
                .collect::<Vec<_>>(),
            ["bg_first", "bg_tied"]
        );
        assert_eq!(store.paused_tasks_for_parent("head").unwrap(), oracle);
        assert!(store.paused_tasks_for_parent("absent").unwrap().is_empty());
        let plan = store
            .with_read(|c| {
                c.prepare(&format!(
                    "EXPLAIN QUERY PLAN {}",
                    super::PAUSED_TASKS_FOR_PARENT_SQL
                ))?
                .query_map(["head"], |r| r.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert!(
            plan.iter()
                .any(|p| p.contains("SCAN p USING INDEX manager_task_pause_active_idx")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|p| p.starts_with("SEARCH t USING INDEX ")
                    && p.contains("(background_task_id=?")),
            "{plan:?}"
        );
        assert!(
            !plan
                .iter()
                .any(|p| p.contains("manager_task_parent_created_idx")),
            "must not visit all child history: {plan:?}"
        );

        let held = store.write_ledger_gate.lock().unwrap();
        std::thread::scope(|scope| {
            let (send, receive) = std::sync::mpsc::channel();
            let reader = std::sync::Arc::clone(&store);
            scope.spawn(move || send.send(reader.paused_tasks_for_parent("head")).unwrap());
            let result = receive.recv_timeout(std::time::Duration::from_secs(2));
            drop(held);
            assert_eq!(
                result
                    .expect("board pause annotations must not wait for the writer")
                    .unwrap(),
                oracle
            );
        });
    }

    #[test]
    fn owner_pause_store_reopen_retains_pause_queue_and_events() {
        let scratch = crate::ScratchDir::new("owner-pause-restart");
        let desc = crate::dev_descriptor(
            "owner-pause-restart",
            scratch.path().join("store.db").to_string_lossy(),
        );
        {
            let store = crate::open_migrated_for_tests(&desc).unwrap();
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: "bg_pause".into(),
                        parent_session_id: Some("head".into()),
                        status_snapshot: "running".into(),
                        task_state: Some("running".into()),
                        ..Default::default()
                    },
                    1,
                )
                .unwrap();
            assert!(store
                .record_task_pause("bg_pause", "head", "design review", Some("run-1"), 2)
                .unwrap());
            assert!(!store
                .record_task_pause("bg_pause", "head", "repeat", Some("run-1"), 3)
                .unwrap());
            store
                .queue_paused_task_message("bg_pause", "steer-1", "retain this constraint", 4)
                .unwrap();
            store
                .prepare_task_resume("bg_pause", "frozen continue turn", "resume-1", "[]")
                .unwrap();
            assert!(store
                .record_paused_slot_release("bg_pause", false, 4)
                .unwrap());
            assert!(store
                .record_paused_slot_release("bg_pause", true, 5)
                .unwrap());
            assert!(store
                .record_paused_slot_release("bg_pause", true, 6)
                .unwrap());
        }
        let store = crate::open_migrated_for_tests(&desc).unwrap();
        assert!(store.is_task_paused("bg_pause").unwrap());
        assert_eq!(
            store.get_task_pause("bg_pause").unwrap().unwrap().reason,
            "design review"
        );
        assert_eq!(
            store.paused_task_messages("bg_pause").unwrap(),
            ["retain this constraint"]
        );
        assert_eq!(
            store
                .get_task_pause("bg_pause")
                .unwrap()
                .unwrap()
                .resume_prompt
                .as_deref(),
            Some("frozen continue turn")
        );
        assert_eq!(store.task_pause_events("bg_pause").unwrap().len(), 1);
        let progress: serde_json::Value = serde_json::from_str(
            store
                .get_task("bg_pause")
                .unwrap()
                .unwrap()
                .progress_json
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(progress["ownerPauseStoppedAt"], 2);
        assert_eq!(progress["ownerResumeQueuedAt"], 5);
        store.end_task_pause("bg_pause", "resumed", 5).unwrap();
        assert!(!store.is_task_paused("bg_pause").unwrap());
        let progress: serde_json::Value = serde_json::from_str(
            store
                .get_task("bg_pause")
                .unwrap()
                .unwrap()
                .progress_json
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        assert!(progress.get("ownerResumeQueuedAt").is_none());
        assert_eq!(
            store.task_pause_events("bg_pause").unwrap()[1]["kind"],
            "resumed"
        );
    }

    #[test]
    fn owner_pause_atomically_blocks_completion_and_failure_but_not_explicit_cancel() {
        let scratch = crate::ScratchDir::new("owner-pause-cas");
        let desc = crate::dev_descriptor(
            "owner-pause-cas",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&desc).unwrap();
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_pause".into(),
                    parent_session_id: Some("head".into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        assert!(!store
            .record_task_pause("bg_pause", "other", "foreign", None, 2)
            .unwrap());
        assert!(store
            .record_task_pause("bg_pause", "head", "hold", None, 2)
            .unwrap());
        let completing = TaskStateUpdate {
            task_state: Some("completing".into()),
            ..Default::default()
        };
        assert!(matches!(
            store
                .claim_completing("bg_pause", &completing, task.row_version, 100, 101)
                .unwrap(),
            TaskCasOutcome::Lost
        ));
        let failure = TaskStateUpdate {
            task_state: Some("error".into()),
            ..Default::default()
        };
        assert!(matches!(
            store
                .update_task_state("bg_pause", &failure, task.row_version, 102)
                .unwrap(),
            TaskCasOutcome::Lost
        ));
        let stale_verdict = TaskStateUpdate {
            progress_json: Some("{\"stallWatch\":{\"status\":\"possibly_stalled\"}}".into()),
            ..Default::default()
        };
        assert!(matches!(
            store
                .update_task_state("bg_pause", &stale_verdict, task.row_version, 102)
                .unwrap(),
            TaskCasOutcome::Lost
        ));
        let cancel = TaskStateUpdate {
            task_state: Some("cancelled".into()),
            ..Default::default()
        };
        assert!(matches!(
            store
                .update_task_state("bg_pause", &cancel, task.row_version, 103)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert!(!store.is_task_paused("bg_pause").unwrap());
    }

    #[test]
    fn owner_pause_ends_in_the_same_commit_as_a_terminal_cancel_with_intents() {
        let scratch = crate::ScratchDir::new("owner-pause-terminal-cancel");
        let desc = crate::dev_descriptor(
            "owner-pause-terminal-cancel",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&desc).unwrap();
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_pause".into(),
                    parent_session_id: Some("head".into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        assert!(store
            .record_task_pause("bg_pause", "head", "hold", None, 2)
            .unwrap());
        let cancel = TaskStateUpdate {
            task_state: Some("cancelled".into()),
            status_snapshot: Some("cancelled".into()),
            ..Default::default()
        };
        assert!(matches!(
            store
                .terminalize_with_intents(
                    "bg_pause",
                    &cancel,
                    task.row_version,
                    &[],
                    false,
                    false,
                    3
                )
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        assert!(!store.is_task_paused("bg_pause").unwrap());
        assert_eq!(
            store.task_pause_events("bg_pause").unwrap()[1]["kind"],
            "cancelled"
        );
        // With the hold gone, the cancel's own follow-up write to the row is admitted.
        let cancelled = store.get_task("bg_pause").unwrap().unwrap();
        let observation = TaskStateUpdate {
            progress_json: Some("{\"cancellationObservation\":{}}".into()),
            ..Default::default()
        };
        assert!(matches!(
            store
                .update_task_state("bg_pause", &observation, cancelled.row_version, 4)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
    }

    /// A paused worker's unsettled prompt waits on its owner's resume, not on delivery.
    /// The health backlog leaves it out while the pause is open (whether the prompt names
    /// the task or only the worker's session) and counts it again once the pause ends;
    /// the totals count it throughout.
    #[test]
    fn health_backlog_skips_prompts_an_open_pause_holds_until_the_resume() {
        use prefrontal_core::effects::store::EffectStore;
        use prefrontal_core::effects::types::{IntentOutcome, RecordIntentInput};
        let scratch = crate::ScratchDir::new("pause-held-backlog");
        let desc = crate::dev_descriptor(
            "pause-held-backlog",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&desc).unwrap();
        store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_held".into(),
                    parent_session_id: Some("head".into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET session_id='ses_held' WHERE background_task_id='bg_held'",
                    [],
                )
            })
            .unwrap();
        for (effect_id, task_id) in [
            ("prompt-by-task", Some("bg_held")),
            ("prompt-by-session", None),
        ] {
            let input = RecordIntentInput {
                effect_id: effect_id.into(),
                task_id: task_id.map(Into::into),
                effect_type: "prompt_session".into(),
                target_session: Some("ses_held".into()),
                owner_provider: "substrate:broca".into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: "{}".into(),
                reconcile_deadline: None,
            };
            store.record_intent(&input, 10).unwrap();
            store
                .settle_intent(effect_id, 0, &IntentOutcome::OutcomeUnknown, 20)
                .unwrap();
        }
        let backlog = |store: &crate::AlfonsoCoreStore| {
            let counts = store.count_unsettled_intents().unwrap();
            (
                store.list_unsettled_critical_intents().unwrap().len(),
                counts.outcome_unknown_critical,
                counts.outcome_unknown,
            )
        };
        assert_eq!(backlog(&store), (2, 2, 2));
        assert!(store
            .record_task_pause("bg_held", "head", "account wait", None, 30)
            .unwrap());
        assert_eq!(
            backlog(&store),
            (0, 0, 2),
            "an open pause holds both prompts, so neither is a delivery backlog"
        );
        store.end_task_pause("bg_held", "resumed", 40).unwrap();
        assert_eq!(
            backlog(&store),
            (2, 2, 2),
            "once the pause ends the prompts are a delivery backlog again"
        );
    }
}
