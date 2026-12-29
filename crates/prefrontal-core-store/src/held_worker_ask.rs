//! Provider custody for worker asks. Neither holds nor unacked results expire.
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_tool_provider::{
    late_results::{Cursor, LateEntry, LateResultsReply},
    result::{ContentPart, ToolResult},
    scope::ScopeIdentity,
    withdraw::{CompletedResult, WithdrawAnswer},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

pub const BROCA: &str = "reserved:broca";
pub const CANCELLED_PROCEED_TEXT: &str = "The question was cancelled (task shutting down or no answer within the window). Proceed with your best judgment / your stated default.";

pub(crate) const ENDED_HELD_ASK_SQL: &str =
    "SELECT h.state,(SELECT COALESCE(task_state,status_snapshot) FROM manager_task WHERE background_task_id=a.task_id),
        a.answered_at IS NULL AND a.auto_proceeded_at IS NULL AND COALESCE(a.resolution,'')!='execution_superseded',
        a.canceled_at IS NOT NULL OR COALESCE(a.asked_at<(SELECT started_at FROM manager_task WHERE background_task_id=a.task_id),0),
        a.request_id,a.question
     FROM ask_requests a LEFT JOIN held_worker_ask h ON h.request_id=a.request_id
     WHERE a.task_id=?1
     ORDER BY a.asked_at DESC,a.rowid DESC LIMIT 1";

pub struct HeldWorkerAsk<'a> {
    pub call_key: &'a str,
    pub scope: ScopeIdentity,
}

fn json_err(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

/// The legacy timed ask call and the persistent late-result feed return the same final tool body.
pub fn answer_result(id: &str, answer: &str, mut metadata: Value) -> Value {
    metadata["request_id"] = json!(id);
    metadata["answer"] = json!(answer);
    let mut result = ToolResult::new(vec![ContentPart::text(answer)]);
    result.is_error = Some(false);
    result.structured_content = metadata.as_object().cloned();
    serde_json::to_value(result).expect("ask answer serializes")
}

pub fn cancelled_result() -> Value {
    let mut result = ToolResult::new(vec![ContentPart::text(CANCELLED_PROCEED_TEXT)]);
    result.is_error = Some(false);
    serde_json::to_value(result).expect("ask cancellation serializes")
}

pub(crate) fn record_conn(
    conn: &Connection,
    hold: &HeldWorkerAsk<'_>,
    request_id: &str,
    task_id: &str,
    metadata: &Value,
) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO held_worker_ask(carrier,call_key,request_id,task_id,owner,scope_ref,scope_epoch,metadata_json,state)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'held')",
        params![BROCA,hold.call_key,request_id,task_id,hold.scope.owner,hold.scope.scope_ref,crate::sql_int::bind(hold.scope.scope_epoch)?,metadata.to_string()])?;
    Ok(())
}

/// Even a withdrawn or acked held ask owns its answer's delivery path: no worker inbox fallback may send a second copy.
pub(crate) fn owns_conn(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM held_worker_ask WHERE request_id=?1)",
        [id],
        |r| r.get(0),
    )
}

/// The caller has claimed a terminal task for a follow-up. Its previous run's
/// unanswered held calls cannot receive answers or cancellation results in the
/// new run, including calls already canceled during terminalization.
pub(crate) fn supersede_unanswered_for_task_conn(
    conn: &Connection,
    task_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let ids = conn
        .prepare("SELECT a.request_id FROM ask_requests a JOIN held_worker_ask h ON h.request_id=a.request_id
            WHERE a.task_id=?1 AND a.answered_at IS NULL AND a.auto_proceeded_at IS NULL
                AND COALESCE(a.resolution,'')!='execution_superseded'")?
        .query_map([task_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ids {
        conn.execute(
            "DELETE FROM held_worker_ask_result WHERE (carrier,call_key) IN
            (SELECT carrier,call_key FROM held_worker_ask WHERE request_id=?1)",
            [&id],
        )?;
        conn.execute(
            "UPDATE held_worker_ask SET state='withdrawn' WHERE request_id=?1",
            [&id],
        )?;
        conn.execute(
            "UPDATE ask_requests SET canceled_at=COALESCE(canceled_at,?2),
            resolution_at=MAX(?2,COALESCE(resolution_at,0)),resolution='execution_superseded'
            WHERE request_id=?1",
            params![id, now],
        )?;
        crate::effects::retire_ask_reminders_for_resolved_ask_conn(conn, &id, now)?;
    }
    Ok(())
}

pub(crate) fn settle_conn(conn: &Connection, id: &str, now: i64) -> rusqlite::Result<bool> {
    if !owns_conn(conn, id)? {
        return Ok(false);
    }
    let identity: Option<(String, String, u64, String, String)> = conn.query_row(
        "SELECT owner,scope_ref,scope_epoch,call_key,metadata_json FROM held_worker_ask WHERE request_id=?1 AND state='held'",
        [id], |r| Ok((r.get(0)?,r.get(1)?,crate::sql_int::get(r, 2)?,r.get(3)?,r.get(4)?))).optional()?;
    let Some((owner, scope_ref, epoch, call_key, metadata)) = identity else {
        return Ok(true);
    };
    let Some(ask) = crate::ask::get_ask_conn(conn, id)? else {
        return Ok(true);
    };
    let task_run: Option<(String, Option<i64>)> = conn.query_row("SELECT COALESCE(task_state,status_snapshot),started_at FROM manager_task WHERE background_task_id=?1",
        [&ask.task_id], |r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let task_state = task_run.as_ref().map(|(state, _)| state.as_str());
    let terminal = task_state
        .and_then(prefrontal_core::manager::task_state::parse_state_token)
        .is_some_and(|state| state.is_terminal())
        || task_run
            .and_then(|(_, started)| started)
            .is_some_and(|started| ask.asked_at < started);
    // A stopped worker reads the answer in its resume turn, not through the old
    // held call. Leave it unconsumed if resume has not started gathering input.
    if !terminal
        && ask.canceled_at.is_none()
        && ask.answered_at.is_some()
        && conn.execute(
            "UPDATE held_worker_ask SET state='withdrawn' WHERE request_id=?1
             AND EXISTS (SELECT 1 FROM manager_task_pause
                         WHERE background_task_id=?2 AND resumed_at IS NULL
                           AND resume_send_id IS NULL)",
            params![id, ask.task_id],
        )? != 0
    {
        return Ok(true);
    }
    if terminal
        && ask.answered_at.is_none()
        && ask.canceled_at.is_none()
        && ask.auto_proceeded_at.is_none()
    {
        conn.execute("UPDATE ask_requests SET canceled_at=?2,resolution_at=?2,resolution='canceled' WHERE request_id=?1",params![id,now])?;
    }
    let result = if ask.canceled_at.is_some()
        || terminal && ask.answered_at.is_none() && ask.auto_proceeded_at.is_none()
    {
        cancelled_result()
    } else if ask.answered_at.is_some() || ask.auto_proceeded_at.is_some() {
        let metadata = serde_json::from_str(&metadata).map_err(json_err)?;
        answer_result(
            id,
            ask.answer
                .as_deref()
                .or(ask.default_decision.as_deref())
                .unwrap_or("Proceed with your best judgment."),
            metadata,
        )
    } else {
        return Ok(true);
    };
    let settled_at = ask
        .canceled_at
        .or(ask.answered_at)
        .or(ask.auto_proceeded_at)
        .unwrap_or(now);
    let entry = LateEntry::new(
        "result",
        owner,
        scope_ref,
        epoch,
        BROCA,
        &call_key,
        format!("worker-ask:{call_key}"),
        settled_at.max(0) as u64,
    )
    .with_result(result);
    conn.execute(
        "INSERT INTO held_worker_ask_result(carrier,call_key,entry_json) VALUES (?1,?2,?3)",
        params![
            BROCA,
            call_key,
            serde_json::to_string(&entry).map_err(json_err)?
        ],
    )?;
    let seq = conn.last_insert_rowid();
    crate::bus_outbox::write_outbox(
        conn,
        &crate::bus_outbox::OutboxRow {
            outbox_seq: 0,
            msg_id: format!("late_result:broca:{seq}"),
            family: "late_result".into(),
            subject: None,
            object_kind: "held_worker_ask_result".into(),
            object_key: seq.to_string(),
            object_key2: None,
            context_json: None,
            payload_json: Some(format!("{{\"seq\":{seq}}}")),
            created_at: now,
            published_at: None,
            stream_seq: None,
            attempts: 0,
            last_error: None,
        },
    )?;
    conn.execute(
        "UPDATE held_worker_ask SET state='published' WHERE request_id=?1",
        [id],
    )?;
    // Core has committed the only delivery path. Ack means carrier custody, not model observation.
    conn.execute("UPDATE ask_requests SET consumed_at=COALESCE(consumed_at,?2),resolution_at=COALESCE(resolution_at,?2),
        claimed_at=NULL,claimed_by=NULL WHERE request_id=?1", params![id,now])?;
    conn.execute("UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?2
        WHERE family='parent_answer_to_worker' AND json_extract(source_json,'$.key')=?1 AND state='pending'", params![id,now])?;
    Ok(true)
}

#[cfg(test)]
mod tests;

impl AlfonsoCoreStore {
    pub fn held_worker_ask_scope(
        &self,
        call_key: &str,
    ) -> Result<Option<ScopeIdentity>, CoreStoreError> {
        self.with_read(|conn| conn.query_row("SELECT owner,scope_ref,scope_epoch FROM held_worker_ask WHERE carrier=?1 AND call_key=?2",
            params![BROCA,call_key], |r| Ok(ScopeIdentity { owner:r.get(0)?, scope_ref:r.get(1)?, scope_epoch:crate::sql_int::get(r, 2)? })).optional())
    }

    pub fn is_held_worker_ask(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| owns_conn(conn, id))
    }

    pub fn task_has_held_worker_ask(&self, task_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| conn.query_row("SELECT EXISTS(SELECT 1 FROM held_worker_ask WHERE task_id=?1 AND state IN ('held','published'))",
            [task_id], |r| r.get(0)))
    }

    /// Whether the task has a held ask with no answer yet. A `published` ask has its
    /// answer on the carrier's feed and only waits for the carrier's acknowledgement.
    pub fn task_has_unanswered_held_worker_ask(
        &self,
        task_id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM held_worker_ask WHERE task_id=?1 AND state='held')",
                [task_id],
                |r| r.get(0),
            )
        })
    }

    pub fn task_has_ended_held_worker_ask(&self, task_id: &str) -> Result<bool, CoreStoreError> {
        Ok(self.latest_ended_held_worker_question(task_id)?.is_some())
    }

    /// Return the request ID and text only if the task's newest ask was held and ended unanswered.
    pub fn latest_ended_held_worker_question(
        &self,
        task_id: &str,
    ) -> Result<Option<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            let latest = conn
                .query_row(ENDED_HELD_ASK_SQL, [task_id], |r| {
                    Ok((
                        r.get::<_, Option<String>>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, bool>(2)?,
                        r.get::<_, bool>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                    ))
                })
                .optional()?;
            Ok(latest.and_then(
                |(state, task_state, unresolved, canceled_or_restarted, request_id, question)| {
                    (unresolved
                        && state.is_some()
                        && (state.as_deref() == Some("withdrawn")
                            || canceled_or_restarted
                            || task_state
                                .as_deref()
                                .and_then(prefrontal_core::manager::task_state::parse_state_token)
                                .is_some_and(|state| state.is_terminal())))
                    .then_some((request_id, question))
                },
            ))
        })
    }

    pub fn held_worker_ask_started_at(&self, task_id: &str) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| conn.query_row(
            "SELECT a.asked_at FROM held_worker_ask h JOIN ask_requests a ON a.request_id=h.request_id
             JOIN manager_task t ON t.background_task_id=h.task_id
             WHERE h.task_id=?1 AND h.state IN ('held','published')
               AND a.asked_at>=COALESCE(t.started_at,t.time_created)
             ORDER BY a.asked_at DESC LIMIT 1", [task_id], |r| r.get(0)).optional())
    }

    pub fn held_worker_ask_results(
        &self,
        incarnation: &str,
        since: u64,
        limit: u32,
        now: i64,
    ) -> Result<(u64, LateResultsReply), CoreStoreError> {
        self.with_conn(|conn| {
            let tx=rusqlite::Transaction::new_unchecked(conn,rusqlite::TransactionBehavior::Immediate)?;
            // Cancellation and manual resolution may use any ask writer. Materialize them
            // from durable state on pull, including after a core restart.
            let ids=tx.prepare("SELECT request_id FROM held_worker_ask WHERE state='held'")?.query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            for id in ids { settle_conn(&tx,&id,now)?; }
            let head: u64=tx.query_row("SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='held_worker_ask_result'),0)",[],|r|crate::sql_int::get(r, 0))?;
            let mut rows=tx.prepare("SELECT seq,entry_json FROM held_worker_ask_result WHERE carrier=?1 AND seq>?2 ORDER BY seq LIMIT ?3")?
                .query_map(params![BROCA,i64::try_from(since).unwrap_or(i64::MAX),limit.clamp(1,1000)+1],|r|Ok((crate::sql_int::get::<u64>(r, 0)?,r.get::<_,String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let more=rows.len()>limit.clamp(1,1000) as usize;
            if more { rows.pop(); }
            let seq=rows.last().map(|r|r.0).unwrap_or(head);
            let entries=rows.into_iter().map(|(_,entry)|serde_json::from_str(&entry).map_err(json_err)).collect::<rusqlite::Result<Vec<_>>>()?;
            tx.commit()?;
            Ok((head,LateResultsReply { entries,cursor:Cursor {provider_incarnation:incarnation.into(),seq},more }))
        })
    }

    /// Mark every result at or below `through` acknowledged and drop it from
    /// the feed. Returns the call keys acknowledged, so the caller can log them:
    /// once deleted, nothing else records which acknowledgement covered a call.
    pub fn ack_held_worker_ask_results(&self, through: u64) -> Result<Vec<String>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let acked = tx
                .prepare("SELECT call_key FROM held_worker_ask_result WHERE carrier=?1 AND seq<=?2 ORDER BY seq")?
                .query_map(params![BROCA, crate::sql_int::bind(through)?], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            tx.execute(
                "UPDATE held_worker_ask SET state='acked' WHERE carrier=?1 AND call_key IN
                (SELECT call_key FROM held_worker_ask_result WHERE carrier=?1 AND seq<=?2)",
                params![BROCA, crate::sql_int::bind(through)?],
            )?;
            tx.execute(
                "DELETE FROM held_worker_ask_result WHERE carrier=?1 AND seq<=?2",
                params![BROCA, crate::sql_int::bind(through)?],
            )?;
            tx.commit()?;
            Ok(acked)
        })
    }

    pub fn withdraw_held_worker_ask(
        &self,
        call_key: &str,
        now: i64,
    ) -> Result<WithdrawAnswer, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let record: Option<(String, String)> = tx
                .query_row(
                    "SELECT request_id,state FROM held_worker_ask WHERE carrier=?1 AND call_key=?2",
                    params![BROCA, call_key],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((id, mut state)) = record else {
                return Ok(WithdrawAnswer::UnknownCall);
            };
            if state == "held" {
                // An ask may already be resolved without a published feed entry.
                settle_conn(&tx, &id, now)?;
                state = tx.query_row(
                    "SELECT state FROM held_worker_ask WHERE request_id=?1",
                    [&id],
                    |row| row.get(0),
                )?;
            }
            let answer = match state.as_str() {
                "withdrawn" => WithdrawAnswer::Withdrawn,
                "published" => {
                    let entry: String = tx.query_row(
                        "SELECT entry_json FROM held_worker_ask_result WHERE carrier=?1 AND call_key=?2",
                        params![BROCA, call_key],
                        |row| row.get(0),
                    )?;
                    let entry: LateEntry = serde_json::from_str(&entry).map_err(json_err)?;
                    WithdrawAnswer::Completed {
                        result: CompletedResult::Retained(
                            entry.result.ok_or(rusqlite::Error::InvalidQuery)?,
                        ),
                    }
                }
                // All settled asks return a successful tool result, including the
                // instruction to proceed when the question was cancelled.
                "acked" => WithdrawAnswer::Completed {
                    result: CompletedResult::OutcomeOnly("ok".into()),
                },
                "held" => {
                    tx.execute(
                        "UPDATE held_worker_ask SET state='withdrawn' WHERE request_id=?1",
                        [&id],
                    )?;
                    tx.execute("UPDATE ask_requests SET canceled_at=COALESCE(canceled_at,?2),resolution_at=COALESCE(resolution_at,?2),resolution='canceled' WHERE request_id=?1",params![id,now])?;
                    crate::effects::retire_ask_reminders_for_resolved_ask_conn(&tx, &id, now)?;
                    WithdrawAnswer::Withdrawn
                }
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            tx.commit_input()?;
            Ok(answer)
        })
    }
}
