//! Atomic deferrals on the existing durable send schedules.

use rusqlite::{params, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

fn selection_owner_awake(
    conn: &rusqlite::Connection,
    persisted: Option<String>,
    legacy_session: Option<&str>,
    task: Option<&str>,
) -> rusqlite::Result<bool> {
    use crate::inbox::InboxTarget;

    let owner = match (persisted, legacy_session) {
        (Some(owner), _) => Some(owner),
        (None, Some(session)) => {
            match crate::inbox::resolve_session_target_tx(conn, task, session)? {
                Ok(InboxTarget::Head(owner)) => Some(owner),
                Ok(InboxTarget::Worker(parent)) => conn
                    .query_row(
                        "SELECT agent_id FROM work_owner WHERE kind='task' AND id=?1",
                        [parent],
                        |row| row.get(0),
                    )
                    .optional()?,
                Err(_) => None,
            }
        }
        (None, None) => None,
    };
    let Some(owner) = owner else {
        return Ok(false);
    };
    let live: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
        [&owner],
        |row| row.get(0),
    )?;
    Ok(live && !crate::inbox::head_move_hold_active(conn, owner)?)
}

// Older versions recorded deliberate account waits without hold metadata. Read
// their structured retry clock as a hold too, without rewriting stored receipts.
pub(crate) const ACCOUNT_WAIT_HELD_CLAUSE: &str =
    "(status IN ('sent_pending','outcome_unknown') AND (hold_reason IS 'account_wait' OR \
    (hold_reason IS NULL AND CASE WHEN json_valid(error_json) THEN \
        json_type(error_json, '$.routingWait') = 'object' \
        AND json_type(error_json, '$.routingWait.reason') = 'text' \
        AND json_type(error_json, '$.routingWait.retry_at') = 'integer' \
        AND json_type(error_json, '$.routingWait.deadline') = 'integer' \
        ELSE 0 END)))";

// When a provider retry ends on an account limit, a new continuation retries
// after checking account availability instead of redelivering the old retry.
// Keep the old intent for reconciliation, but hide it from the backlog while
// the continuation is live. The continuation has its own account-wait hold:
// if that hold is lost, it becomes visible even while the old retry is hidden.
pub(crate) const PROVIDER_RETRY_WITH_LIVE_ACCOUNT_REPROBE_CLAUSE: &str =
    "(effect_intent.effect_id GLOB 'broca-provider-retry-*' \
    AND effect_intent.task_id IS NOT NULL AND EXISTS(SELECT 1 \
        FROM effect_intent account_reprobe \
        WHERE account_reprobe.task_id = effect_intent.task_id \
        AND account_reprobe.status IN ('sent_pending','outcome_unknown') \
        AND substr(account_reprobe.effect_id,1,\
            length('account-reprobe-' || effect_intent.task_id || '-')) = \
            'account-reprobe-' || effect_intent.task_id || '-'))";

pub(crate) fn refuse_cancelled_quota_move_tx(
    tx: &rusqlite::Transaction<'_>,
    effect: &str,
    item: &str,
) -> rusqlite::Result<bool> {
    let previous: Option<String> = tx
        .query_row(
            "SELECT json_extract(payload_json,'$.taskId') FROM effect_intent
         WHERE effect_id=?1 AND effect_type='quota_model_move'
           AND json_extract(payload_json,'$.itemId')=?2
           AND status IN ('sent_pending','outcome_unknown')",
            params![effect, item],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let Some(previous) = previous else {
        return Ok(false);
    };
    let text =
        "Core didn't move this worker to another model because its owner cancelled the slice.";
    let error = serde_json::json!({"message":text,"reason":"owner_cancelled"}).to_string();
    tx.execute(
        "UPDATE manager_task SET last_error=?2,
        progress_json=json_set(COALESCE(progress_json,'{}'),'$.quotaModelMove',json(?3)),
        row_version=row_version+1 WHERE background_task_id=?1",
        params![previous, text, error],
    )?;
    tx.execute(
        "UPDATE effect_intent SET status='superseded',error_code='quota_model_move_cancelled',
        error_json=?2,settled_at=COALESCE(settled_at,?3),next_reconcile_at=NULL WHERE effect_id=?1",
        params![effect, error, crate::now_ms()],
    )?;
    Ok(true)
}

impl AlfonsoCoreStore {
    pub fn latest_spend_model_move(
        &self,
        task_id: &str,
        for_launch: bool,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                // The range is a search by the primary key; `.` follows `-` in byte order.
                "SELECT effect_id FROM effect_intent
             WHERE effect_id>='spend-model-move-'||?1||'-' AND effect_id<'spend-model-move-'||?1||'.'
             AND effect_type='quota_model_move' AND error_code='spend_limit_reached'
             AND ((?2 AND status IN ('sent_pending','outcome_unknown','completed')
                   AND json_extract(payload_json,'$.selected')=1)
               OR (NOT ?2 AND status IN ('sent_pending','outcome_unknown')))
             ORDER BY created_at DESC LIMIT 1",
                params![task_id, for_launch],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn refuse_cancelled_quota_move(&self, effect: &str) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let cancelled: Option<String> = tx
                .query_row(
                    "SELECT w.id FROM effect_intent e JOIN work_items w
                 ON w.id=json_extract(e.payload_json,'$.itemId') WHERE e.effect_id=?1
                 AND e.effect_type='quota_model_move' AND w.status='cancelled'",
                    [effect],
                    |row| row.get(0),
                )
                .optional()?;
            let refused = match cancelled {
                Some(item) => refuse_cancelled_quota_move_tx(&tx, effect, &item)?,
                None => false,
            };
            tx.commit_input()?;
            Ok(refused)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Close the coordinator once its source worker has durably failed. Unlike a
    /// host send, this effect is born in reconciliation, not pending dispatch.
    pub fn finish_unavailable_spend_move(
        &self,
        effect: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        use prefrontal_core::manager::SPEND_CONTINUATION_MODEL_UNAVAILABLE;

        self.with_conn(|conn| {
            conn.execute(
                "UPDATE effect_intent SET status='terminal',terminal_reason=?2,settled_at=?3,
                        next_reconcile_at=NULL,hold_reason=NULL,hold_recheck_at=NULL
                 WHERE effect_id=?1 AND effect_type='quota_model_move'
                   AND error_code='spend_limit_reached' AND status IN ('sent_pending','outcome_unknown')
                   AND EXISTS (SELECT 1 FROM manager_task
                     WHERE background_task_id=json_extract(effect_intent.payload_json,'$.taskId')
                       AND terminal_reason=?2)",
                params![effect, SPEND_CONTINUATION_MODEL_UNAVAILABLE, now],
            )?;
            Ok(())
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// The work item's history entry, the owner's notice and the coordinator's
    /// completion share one commit,
    /// so replay cannot lose or duplicate the model-move notice.
    pub fn complete_quota_model_move(
        &self,
        effect: &str,
        previous: &str,
        successor: &str,
        text: &str,
        other_model: bool,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let parent: Option<String> = tx.query_row(
                "SELECT parent_session_id FROM manager_task WHERE background_task_id=?1",
                [previous], |row| row.get(0),
            )?;
            let result = serde_json::json!({"message":text,"execution":successor}).to_string();
            if let Some(parent) = parent {
                let notice = crate::inbox::CoreNotice {
                    family:"worker_model_move", idempotency_key:effect.into(), text:text.into(),
                    read_more:format!("work show for execution {successor}"),
                    source:serde_json::json!({"taskId":successor,"previousExecution":previous}),
                    template:None, slots:Default::default(), replace_key:None,
                    attention:cortexkit_role_agent_inbox::post::Attention::Wake,
                };
                crate::inbox::insert_for_session_tx(&tx, Some(successor), &parent, &notice, now)?;
            }
            tx.execute("UPDATE manager_task SET last_error=?2,
                progress_json=json_set(COALESCE(progress_json,'{}'),'$.quotaModelMove',json(?3)),
                row_version=row_version+1 WHERE background_task_id=?1",
                params![previous,text,result])?;
            tx.execute("UPDATE manager_task SET
                progress_json=json_set(COALESCE(progress_json,'{}'),'$.spendMoveNotice',
                    json_object('text',?2,'other_model',json(?4))),
                row_version=row_version+1 WHERE background_task_id=?1
                AND EXISTS (SELECT 1 FROM effect_intent WHERE effect_id=?3
                    AND error_code='spend_limit_reached' AND status IN ('sent_pending','outcome_unknown'))",
                params![successor,text,effect,other_model.to_string()])?;
            tx.execute("UPDATE effect_intent SET status='completed',result_json=?2,
                settled_at=COALESCE(settled_at,?3),next_reconcile_at=NULL
                WHERE effect_id=?1 AND effect_type='quota_model_move' AND status IN ('sent_pending','outcome_unknown')",
                params![effect,result,now])?;
            tx.commit_input()
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Freeze a core-owned model move before any successor launch. Concurrent
    /// reconcilers must use the same selected route and launch receipt.
    pub fn update_quota_move_payload(
        &self,
        id: &str,
        previous: &str,
        payload: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE effect_intent SET payload_json=?3 WHERE effect_id=?1
                 AND effect_type='quota_model_move' AND payload_json=?2
                 AND status IN ('sent_pending','outcome_unknown')",
                params![id, previous, payload],
            )? == 1)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// A terminal provider run needs a new episode, born with its retry clock
    /// in the same transaction as its identity. A crash cannot make it due early.
    pub fn record_routing_retry_effect(
        &self,
        input: &prefrontal_core::effects::types::RecordIntentInput,
        reason: &str,
        error_json: &str,
        retry_at: i64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            // A cancellation can win between the terminal-run observation and
            // this write. Never arm another episode for a terminal worker. An episode that
            // a pause ended starts afresh, and any other one that has ended stays closed.
            conn.execute("INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,error_code,error_json,next_reconcile_at,reconcile_deadline,created_at,hold_reason,hold_recheck_at) SELECT ?1,?2,?3,?4,?5,?6,?7,?8,'outcome_unknown',?9,?10,?11,?12,?13,'account_wait',?11 WHERE ?2 IS NULL OR EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?2 AND task_state IN ('pending','starting','running') AND recovery_state!='terminal') ON CONFLICT(effect_id) DO UPDATE SET
                payload_json=excluded.payload_json,status=excluded.status,error_code=excluded.error_code,error_json=excluded.error_json,
                next_reconcile_at=excluded.next_reconcile_at,created_at=excluded.created_at,hold_reason=excluded.hold_reason,
                hold_recheck_at=excluded.hold_recheck_at,reconcile_attempts=0,terminal_reason=NULL,settled_at=NULL,body_cleared=0
                WHERE effect_intent.status='superseded' AND effect_intent.terminal_reason='worker_paused'", params![input.effect_id,input.task_id,input.effect_type,input.target_session,input.owner_provider,input.intent_epoch,input.transport,input.payload_json,reason,error_json,retry_at,input.reconcile_deadline,now])?;
            Ok(())
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }
    pub fn routing_wait_for_task(&self, task_id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_conn(|conn| conn.query_row("SELECT error_json FROM effect_intent WHERE task_id=?1 AND status IN ('sent_pending','outcome_unknown') AND json_valid(error_json) AND json_type(error_json,'$.routingWait')='object' ORDER BY created_at LIMIT 1", [task_id], |row| row.get(0)).optional())
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// A later admitted run disproves older account-wait evidence. Keep looking
    /// past obsolete requests so they cannot hide a new refusal.
    pub fn mason_routing_wait_after(
        &self,
        task_id: &str,
        admitted_at: Option<i64>,
    ) -> Result<Option<(String, i64)>, CoreStoreError> {
        self.with_read(|conn| conn.query_row("SELECT error_json,created_at FROM effect_intent
            WHERE task_id=?1 AND status IN ('sent_pending','outcome_unknown') AND json_valid(error_json)
            AND json_extract(error_json,'$.routingWait.deadline')=?3
            AND (?2 IS NULL OR created_at>=?2) ORDER BY created_at LIMIT 1",
            params![task_id,admitted_at,i64::MAX], |row| Ok((row.get(0)?,row.get(1)?))).optional())
            .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn mason_account_continuation_effects(
        &self,
        task_id: &str,
    ) -> Result<Vec<(String, String)>, CoreStoreError> {
        // A read on every account-pause pass; the retirement that follows
        // rechecks each status inside its own write transaction.
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT effect_id,payload_json FROM effect_intent
                WHERE task_id=?1 AND status IN ('sent_pending','outcome_unknown')
                AND substr(effect_id,1,length(?2))=?2",
            )?;
            let prefix = format!("account-reprobe-{task_id}-");
            let rows = statement
                .query_map(params![task_id, prefix], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?
                .collect();
            rows
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn consult_routing_wait(&self, id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT routing_wait_json FROM consult WHERE consult_id=?1",
                [id],
                |row| row.get(0),
            )
        })
        .map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn consult_has_phase_attempt(&self, id: &str, phase: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM llm_attempt WHERE consult_id=?1 AND phase=?2)",
                params![id, phase],
                |row| row.get(0),
            )
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn defer_consult_routing(
        &self,
        id: &str,
        error_json: Option<&str>,
        retry_at: Option<i64>,
    ) -> Result<(), CoreStoreError> {
        self.with_board_input(|conn| {
            conn.execute("UPDATE consult SET routing_wait_json=?2,routing_retry_at=?3 WHERE consult_id=?1 AND phase NOT IN ('done','failed','superseded') AND (routing_wait_json IS NOT ?2 OR routing_retry_at IS NOT ?3)", params![id,error_json,retry_at])?;
            Ok(())
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn defer_consult_routing_in_epoch(
        &self,
        id: &str,
        epoch: i64,
        error_json: Option<&str>,
        retry_at: Option<i64>,
        eligible_since: impl FnOnce() -> Option<i64>,
    ) -> Result<(), CoreStoreError> {
        self.with_board_input(|conn| {
            // Timestamp eligibility on the writer, not when the routing call
            // returned: an older hint may have arrived while the writer was busy.
            conn.execute("WITH evidence(wait_json) AS (SELECT CASE WHEN ?5 IS NULL THEN ?3
                    ELSE json_set(?3,'$.routingPreferencesWait',json_object('phase_epoch',?2,'since',?5)) END)
                UPDATE consult SET routing_wait_json=(SELECT wait_json FROM evidence),routing_retry_at=?4
                WHERE consult_id=?1 AND phase_epoch=?2 AND phase NOT IN ('done','failed','superseded')
                AND (routing_wait_json IS NOT (SELECT wait_json FROM evidence) OR routing_retry_at IS NOT ?4)",
                params![id,epoch,error_json,retry_at,eligible_since()])?;
            Ok(())
        })
    }

    pub fn worker_selection_hint_owner_awake(&self, task_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            let owner: Option<(Option<String>, Option<String>)> = conn.query_row(
                "SELECT o.agent_id, t.parent_session_id FROM manager_task t
                 LEFT JOIN work_owner o ON o.kind='task' AND o.id=t.background_task_id
                 WHERE t.background_task_id=?1 AND t.task_state='pending' AND t.session_id IS NULL
                 AND t.recovery_state IS NOT 'terminal'
                 AND NOT EXISTS(SELECT 1 FROM manager_task_pause p WHERE p.background_task_id=t.background_task_id AND p.resumed_at IS NULL)",
                [task_id], |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()?;
            match owner {
                Some((owner, session)) => selection_owner_awake(conn, owner, session.as_deref(), Some(task_id)),
                None => Ok(false),
            }
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Make only a still-future, explicitly marked selection retry due. Keep
    /// the owner check and both clock updates in one writer transaction.
    pub fn expedite_consult_selection_retries(
        &self,
        hint_at: i64,
        now: impl Fn() -> i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(conn, rusqlite::TransactionBehavior::Immediate)?;
            let candidates = tx.prepare(
                "SELECT c.consult_id, COALESCE(o.agent_id, po.agent_id), COALESCE(c.caller_session, p.caller_session)
                 FROM consult AS c INDEXED BY consult_routing_retry
                 LEFT JOIN work_owner o ON o.kind='consult' AND o.id=c.consult_id
                 LEFT JOIN consult p ON c.consult_role='partition_child' AND p.consult_id=c.parent_consult_id
                 LEFT JOIN work_owner po ON po.kind='consult' AND po.id=p.consult_id
                 WHERE c.routing_retry_at IS NOT NULL AND c.routing_retry_at>MAX(?1,?2)
                   AND c.phase NOT IN ('done','failed','superseded') AND c.fire_state='ready'
                   AND CASE WHEN json_valid(c.routing_wait_json) THEN
                       json_extract(c.routing_wait_json,'$.routingPreferencesWait.phase_epoch')=c.phase_epoch
                       AND json_extract(c.routing_wait_json,'$.routingPreferencesWait.since')<=?1
                        AND (json_type(c.routing_wait_json,'$.routingWait.review_hold')='object'
                            OR json_extract(c.routing_wait_json,'$.routingWait.retry_at')=c.routing_retry_at)
                       AND json_extract(c.routing_wait_json,'$.routingWait.deadline')>MAX(?1,?2)
                   ELSE 0 END
                   AND NOT EXISTS(SELECT 1 FROM consult_pause p WHERE p.consult_id=c.consult_id AND p.resumed_at IS NULL)
                   AND NOT EXISTS(SELECT 1 FROM llm_attempt a WHERE a.consult_id=c.consult_id AND a.state='canceling')"
            )?.query_map(
                params![hint_at, now()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, Option<String>>(2)?)),
            )?.collect::<rusqlite::Result<Vec<_>>>()?;
            let mut changed = 0;
            for (id, owner, session) in candidates {
                if !selection_owner_awake(&tx, owner, session.as_deref(), None).unwrap_or(false) {
                    continue;
                }
                changed += tx.execute(
                    "UPDATE consult SET routing_retry_at=?2,
                     routing_wait_json=json_set(routing_wait_json,'$.routingWait.retry_at',?2)
                     WHERE consult_id=?1 AND routing_retry_at>?2
                     AND json_extract(routing_wait_json,'$.routingWait.deadline')>?2",
                    params![id, now()],
                )?;
            }
            tx.commit_input()?;
            Ok(changed)
        }).map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Preserve the frozen payload and identity while scheduling an admission
    /// refusal. No run was started and no model-route wall is implied.
    pub fn defer_routing_effect(
        &self,
        id: &str,
        epoch: i64,
        reason: &str,
        error_json: &str,
        retry_at: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute("UPDATE effect_intent SET status='outcome_unknown',error_code=?3,error_json=?4,next_reconcile_at=?5,hold_reason='account_wait',hold_policy_revision=NULL,hold_recheck_at=?5,reconcile_attempts=reconcile_attempts+1 WHERE effect_id=?1 AND intent_epoch=?2 AND status IN ('sent_pending','outcome_unknown')", params![id,epoch,reason,error_json,retry_at])? == 1)
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    /// End the account hold before trying delivery. A lost reply from this new
    /// attempt is genuinely unknown and must no longer inherit the old hold.
    /// A re-probe's backlog age starts when the held send is dispatched.
    pub fn release_routing_effect_hold(
        &self,
        id: &str,
        epoch: i64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(&format!("UPDATE effect_intent SET hold_reason=NULL,hold_policy_revision=NULL,hold_recheck_at=NULL,error_code=NULL,error_json=NULL,
                reprobe_dispatched_at=CASE WHEN effect_type='prompt_session' AND effect_id GLOB 'account-reprobe-*'
                                          THEN ?3 ELSE reprobe_dispatched_at END
                WHERE effect_id=?1 AND intent_epoch=?2 AND status IN ('sent_pending','outcome_unknown') AND next_reconcile_at<=?3 AND {ACCOUNT_WAIT_HELD_CLAUSE}"), params![id,epoch,now])?;
            Ok(())
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }

    pub fn defer_routing_attempt(
        &self,
        id: &str,
        error_json: &str,
        retry_at: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute("UPDATE llm_attempt SET error_json=?2,next_action_at=?3,probe_attempts=probe_attempts+1 WHERE attempt_id=?1 AND state='prepared'", params![id,error_json,retry_at])? == 1)
        }).map_err(|e| CoreStoreError::new(e.to_string()))
    }
}

#[cfg(test)]
#[path = "routing_wait_tests.rs"]
mod tests;
