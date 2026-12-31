use super::*;
use crate::user_notice::{own::Thing, system::head_delivery_refusals};
use crate::{AlfonsoCoreStore, CoreStoreError};
use head_delivery_refusals::RefusalScope;
use rusqlite::{params, Transaction, TransactionBehavior};

pub const SPEND_LIMIT_DECLINED: &str = "spend_limit_declined";

macro_rules! refusal_model_sql {
    () => {
        "CASE WHEN json_valid(b.plan_json) THEN
            CASE WHEN COALESCE(json_type(b.plan_json,'$.model'),'null')='null'
                 THEN b.model_json ELSE b.plan_json -> '$.model' END
          END"
    };
}
pub(crate) use refusal_model_sql;

macro_rules! same_account_route_sql {
    () => {
        concat!(
            "a.residence_epoch=r.account_epoch
         AND b.native_session=json_extract(r.account_binding_json,'$.session')
         AND b.runner_module=json_extract(r.account_binding_json,'$.runner_module')
         AND b.harness=json_extract(r.account_binding_json,'$.harness')
         AND b.project_root=json_extract(r.account_binding_json,'$.project_root')
         AND json(",
            $crate::inbox::refusal_model_sql!(),
            ")=json(r.account_model_json)"
        )
    };
}
pub(crate) use same_account_route_sql;

pub(crate) fn release_spending_decline_on_start(
    c: &Connection,
    agent: &str,
    run: &str,
) -> rusqlite::Result<()> {
    let changed = c.execute(
        "UPDATE runner_head_delivery_refusals SET account_epoch=NULL,account_model_json=NULL,
           account_retry_at_ms=NULL,account_prior_run=NULL,account_binding_json=NULL,notice_account_codes=NULL
         WHERE agent_id=?1 AND account_epoch IS NOT NULL AND account_prior_run IS NOT ?2
           AND json_extract(notice_account_codes,'$[0]')=?3",
        params![agent, run, SPEND_LIMIT_DECLINED],
    )?;
    if changed != 0 {
        c.execute(
            "DELETE FROM runner_head_delivery_refusals WHERE agent_id=?1 AND host_refused=0
             AND agent_refusals=0 AND retry_at_ms IS NULL AND creating_plan_identity IS NULL",
            [agent],
        )?;
    }
    Ok(())
}

/// A runner refusal belongs to the head, not to the delivery that encountered it.
/// Both ordinary and post-hold claims must check it before allocating a send.
pub(super) fn head_blocked(c: &Connection, item: &str, now: i64) -> rusqlite::Result<bool> {
    Ok(agent_held(c, item)? || agent_retry_at(c, item)?.is_some_and(|at| at > now))
}

/// A session refusal holds new items too; an invalid item must not stop its peers.
pub(super) fn agent_retry_at(c: &Connection, item: &str) -> rusqlite::Result<Option<i64>> {
    let Some((agent, retry, account_retry)) = c
        .prepare_cached(
            "SELECT r.agent_id,r.retry_at_ms,r.account_retry_at_ms
         FROM inbox_item i JOIN runner_head_delivery_refusals r
          ON i.target_kind='head' AND i.target_id=r.agent_id WHERE i.item_id=?1",
        )?
        .query_row([item], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, Option<i64>>(2)?,
            ))
        })
        .optional()?
    else {
        return Ok(None);
    };
    let Some(at) = account_retry else {
        return Ok(retry);
    };
    let same_route: bool = c
        .prepare_cached(concat!(
            "SELECT EXISTS(SELECT 1 FROM runner_head_delivery_refusals r
         JOIN agent a USING(agent_id) JOIN runner_head_binding b USING(agent_id)
         WHERE r.agent_id=?1 AND ",
            same_account_route_sql!(),
            ")",
        ))?
        .query_row([agent], |row| row.get(0))?;
    Ok(if same_route {
        Some(retry.map_or(at, |retry| retry.max(at)))
    } else {
        retry
    })
}

pub(super) fn agent_held(c: &Connection, item: &str) -> rusqlite::Result<bool> {
    c.query_row("SELECT EXISTS(SELECT 1 FROM inbox_item i JOIN runner_head_delivery_refusals r
        ON i.target_kind='head' AND i.target_id=r.agent_id WHERE i.item_id=?1 AND r.host_refused=1)",
        [item], |row| row.get(0))
}

/// Let every head that is held because its runner refused the scope be tried
/// once more after a start. The refused send itself is where core takes over a
/// scope that the runner kept (`take_scope_frozen_by_runner`), and a build that
/// couldn't do so yet has left its heads held. A send refused again puts the
/// hold back; the notice stays open until one lands.
pub(super) fn release_scope_holds(c: &Connection) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE runner_head_delivery_refusals AS h SET host_refused=0
         WHERE h.host_refused=1 AND h.module_hold IS NULL AND EXISTS (
             SELECT 1 FROM inbox_item i JOIN inbox_target_refusal r USING(item_id)
             WHERE i.target_kind='head' AND i.target_id=h.agent_id AND i.state='pending'
               AND r.code='scope_owner_mismatch')",
        [],
    )
}

impl AlfonsoCoreStore {
    pub fn inbox_runner_head_spending_refusal(
        &self,
        id: &str,
        now: i64,
    ) -> Result<ReceiptReport, CoreStoreError> {
        self.with_inbox_writer("runner_head_spending_refusal", |conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let Some(attempt) = attempt::get_attempt(&tx, id)? else {
                return Ok(ReceiptReport::default());
            };
            let InboxTarget::Head(agent) = &attempt.target else {
                return Ok(ReceiptReport::default());
            };
            if attempt.adapter != RUNNER_HEAD_ADAPTER || attempt.phase != AttemptPhase::Sending {
                return Ok(ReceiptReport::default());
            }
            let report = attempt::receipt_tx(
                &tx,
                id,
                &ReceiptOutcome::Unsent(ReturnCause::SpendingPlacementChanged),
                now,
                "runner_head_spending_refusal",
            )?;
            if report.changed_items > 0 {
                head_delivery_refusals::spending_refused(&tx, agent, now)?;
            }
            attempt::stamp_returned_with_outcome(&tx, id, now);
            tx.commit_input()?;
            Ok(report)
        })
    }

    /// Account admission refuses the bundle before writing, and blocks other
    /// bundles on the same head binding and model until its next check.
    pub fn inbox_runner_head_account_refusal(
        &self,
        id: &str,
        (code, nested): (&str, Option<&str>),
        retry_at_ms: i64,
        now: i64,
    ) -> Result<ReceiptReport, CoreStoreError> {
        self.with_inbox_writer("runner_head_account_refusal", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(attempt) = attempt::get_attempt(&tx, id)? else {
                return Ok(ReceiptReport::default());
            };
            let InboxTarget::Head(agent) = &attempt.target else {
                return Ok(ReceiptReport::default());
            };
            if attempt.adapter != RUNNER_HEAD_ADAPTER
                || !matches!(attempt.phase, AttemptPhase::Sending | AttemptPhase::Settled)
            {
                return Ok(ReceiptReport::default());
            }
            let mut model = attempt
                .wire_request
                .as_ref()
                .and_then(|request| request.get("model"))
                .map(encode)
                .transpose()?;
            let binding = encode(&attempt.address)?;
            if code == SPEND_LIMIT_DECLINED && model.is_none() {
                // Some programs don't accept a model on the wire. Use the model
                // of the binding the attempt was prepared against, if still current.
                model = tx.query_row(
                    concat!("SELECT ", refusal_model_sql!(), " FROM runner_head_binding b
                        WHERE b.agent_id=?1 AND b.plan_identity=json_extract(?2,'$.plan_identity')"),
                    params![agent, binding],
                    |row| row.get::<_, Option<String>>(0),
                ).optional()?.flatten();
            }
            let same_route = tx.query_row(
                concat!("SELECT EXISTS(SELECT 1 FROM agent a JOIN runner_head_binding b USING(agent_id)
                 WHERE a.agent_id=?1 AND a.residence_epoch=?2
                  AND json(", refusal_model_sql!(), ")=json(?3)
                  AND b.native_session=json_extract(?4,'$.session') AND b.runner_module=json_extract(?4,'$.runner_module')
                  AND b.harness=json_extract(?4,'$.harness') AND b.project_root=json_extract(?4,'$.project_root'))"),
                params![agent, attempt.residence_epoch, model, binding],
                |r| r.get::<_, bool>(0),
            )?;
            let reason =
                nested.map_or_else(|| code.to_owned(), |nested| format!("{code}: {nested}"));
            attempt::record_attempt_refusal(&tx, id, &reason, now)?;
            let cause = if model.is_none() && code != SPEND_LIMIT_DECLINED {
                ReturnCause::RetryAt { retry_at_ms }
            } else {
                ReturnCause::Unblocked
            };
            let report = attempt::receipt_tx(
                &tx,
                id,
                &ReceiptOutcome::Unsent(cause),
                now,
                "runner_adapter",
            )?;
            if let Some(model) = model
                .as_deref()
                .filter(|_| report.changed_items > 0 && same_route)
            {
                head_delivery_refusals::account_refused(
                    &tx,
                    agent,
                    (code, nested),
                    (attempt.residence_epoch, &binding, model),
                    retry_at_ms,
                    now,
                )?;
            }
            attempt::stamp_returned_with_outcome(&tx, id, now);
            tx.commit()?;
            Ok(report)
        })
    }

    /// Return the items after a proven refusal. Only the plan actually sent
    /// may acquire a retry deadline and notice; a newer plan can send at once.
    pub fn inbox_runner_head_creating_refusal(
        &self,
        id: &str,
        sent_plan: &crate::runner_head::CreatingPlan,
        (code, reason): (&str, &str),
        now: i64,
        outside: Option<&str>,
        provider: Option<Thing>,
    ) -> Result<ReceiptReport, CoreStoreError> {
        self.with_inbox_writer("runner_head_creating_refusal", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(attempt) = attempt::get_attempt(&tx, id)? else {
                return Ok(ReceiptReport::default());
            };
            let InboxTarget::Head(agent) = &attempt.target else {
                return Ok(ReceiptReport::default());
            };
            if attempt.adapter != RUNNER_HEAD_ADAPTER || attempt.phase != AttemptPhase::Sending {
                return Ok(ReceiptReport::default());
            }
            let binding = tx.query_row(
                "SELECT b.runner_module,b.harness,b.native_session,b.host_started_at_ms,b.adopted_at_ms
                   FROM runner_head_binding b JOIN agent a USING(agent_id)
                   WHERE b.agent_id=?1 AND b.plan_identity=?2 AND b.project_root=?3
                   AND a.terminal_reason IS NULL AND a.residence_state='live'
                   AND a.residence_harness=b.harness AND json_extract(a.residence_address_json,'$.session')=b.native_session",
                params![agent, sent_plan.identity, sent_plan.project_root],
                |row| Ok(crate::runner_head::RunnerHeadBinding {
                    agent_id: agent.clone(),
                    runner_module: row.get(0)?,
                    harness: row.get(1)?,
                    native_session: row.get(2)?,
                    project_root: sent_plan.project_root.clone(),
                    model: serde_json::Value::Null,
                    plan: serde_json::Value::Null,
                    plan_identity: sent_plan.identity.clone(),
                    host_started_at_ms: row.get(3)?,
                    adopted_at_ms: row.get(4)?,
                }),
            ).optional()?;
            let plan_is_current = binding.is_some_and(|binding| binding.is_pending_broca_start());
            if plan_is_current {
                attempt::record_attempt_refusal(&tx, id, reason, now)?;
                if sign_in_refusal(code) {
                    // The code marks this hold as one that a new sign-in ends early.
                    tx.execute("UPDATE inbox_target_refusal SET code=?2 WHERE item_id IN
                        (SELECT item_id FROM inbox_attempt_member WHERE attempt_id=?1 AND kept=1)", [id, code])?;
                }
            }
            let report = attempt::receipt_tx(&tx, id, &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                now, "runner_head_creating_refusal")?;
            if plan_is_current && report.changed_items > 0 {
                head_delivery_refusals::creating_refused(&tx, agent, &sent_plan.identity, code, now, outside, provider)?;
            }
            attempt::stamp_returned_with_outcome(&tx, id, now);
            tx.commit()?;
            Ok(report)
        })
    }

    /// Record a proven refusal without increasing the agent's slow backoff.
    pub fn inbox_runner_head_retry_refusal(
        &self,
        id: &str,
        (code, outside): (&str, Option<&str>),
        reason: Option<&str>,
        cause: ReturnCause,
        now: i64,
    ) -> Result<ReceiptReport, CoreStoreError> {
        self.with_inbox_writer("runner_head_retry_refusal", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(attempt) = attempt::get_attempt(&tx, id)? else {
                return Ok(ReceiptReport::default());
            };
            let InboxTarget::Head(agent) = &attempt.target else {
                return Ok(ReceiptReport::default());
            };
            if attempt.adapter != RUNNER_HEAD_ADAPTER
                || !matches!(attempt.phase, AttemptPhase::Sending | AttemptPhase::Settled)
            {
                return Ok(ReceiptReport::default());
            }
            if let Some(reason) = reason {
                attempt::record_attempt_refusal(&tx, id, reason, now)?;
            }
            let report = attempt::receipt_tx(
                &tx,
                id,
                &ReceiptOutcome::Unsent(cause),
                now,
                "runner_adapter",
            )?;
            if report.changed_items > 0 {
                head_delivery_refusals::refused(
                    &tx,
                    agent,
                    code,
                    outside,
                    RefusalScope::Item,
                    now,
                    None,
                )?;
            }
            attempt::stamp_returned_with_outcome(&tx, id, now);
            tx.commit()?;
            Ok(report)
        })
    }

    /// A released head gets one resend after its deletion deadline. An owner
    /// refusal (including a refused resend) holds the head without a retry clock.
    pub fn inbox_runner_head_session_refusal(
        &self,
        id: &str,
        (code, message): (&str, &str),
        delete_after_ms: Option<i64>,
        now: i64,
    ) -> Result<ReceiptReport, CoreStoreError> {
        self.with_inbox_writer("runner_head_session_refusal", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(attempt) = attempt::get_attempt(&tx, id)? else {
                return Ok(ReceiptReport::default());
            };
            let InboxTarget::Head(agent) = &attempt.target else {
                return Ok(ReceiptReport::default());
            };
            if attempt.adapter != RUNNER_HEAD_ADAPTER || attempt.phase != AttemptPhase::Sending {
                return Ok(ReceiptReport::default());
            }
            let epoch = attempt.residence_epoch;
            let same_residence = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND residence_epoch=?2)",
                params![agent, epoch], |row| row.get::<_, bool>(0),
            )?;
            if !same_residence {
                let report = attempt::receipt_tx(&tx, id, &ReceiptOutcome::Unsent(ReturnCause::Unblocked), now, "runner_head_session_refusal")?;
                attempt::stamp_returned_with_outcome(&tx, id, now);
                tx.commit()?;
                return Ok(report);
            }
            let released = code == "session_released";
            // Inbox retries allocate new wire send IDs. The claimed items and
            // matching agent residence epoch carry the retry budget across attempts.
            let already_retried = released && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_target_refusal r
                   JOIN inbox_attempt_member m USING(item_id)
                   WHERE m.attempt_id=?1 AND m.kept=1 AND r.code='session_released' AND r.residence_epoch=?2)",
                params![id, epoch], |row| row.get::<_, bool>(0),
            )?;
            let hold = !released || already_retried;
            if hold || delete_after_ms.is_some() {
                tx.execute(
                    "INSERT INTO inbox_target_refusal(item_id,code,reason,permanent,residence_epoch,created_at_ms)
                     SELECT i.item_id,?2,?3,0,?4,?5 FROM inbox_item i JOIN inbox_attempt_member m USING(item_id)
                     WHERE m.attempt_id=?1 AND m.kept=1 AND i.attempt_id=?1 AND i.state='in_flight'
                     ON CONFLICT(item_id) DO UPDATE SET code=excluded.code,reason=excluded.reason,
                       permanent=0,residence_epoch=excluded.residence_epoch,created_at_ms=excluded.created_at_ms",
                    params![id, code, format!("{code}: {message}"), epoch, now],
                )?;
            } else {
                attempt::record_attempt_refusal(&tx, id, &format!("{code}: {message}"), now)?;
            }
            let cause = if hold || delete_after_ms.is_some() {
                ReturnCause::Unblocked
            } else {
                ReturnCause::RetryAt { retry_at_ms: now.saturating_add(REFUSAL_RETRY_MS) }
            };
            let report = attempt::receipt_tx(&tx, id, &ReceiptOutcome::Unsent(cause), now, "runner_head_session_refusal")?;
            if released {
                super::head_catalog::retire_released_session(&tx, &attempt, now)?;
            }
            if report.changed_items > 0 {
                let scope = if hold { RefusalScope::OwnerHold } else { RefusalScope::Item };
                head_delivery_refusals::refused(&tx, agent, code, Some(message), scope, now, None)?;
                if let Some(at) = delete_after_ms.filter(|_| !hold) {
                    // The release deadline is the earliest allowed resend.
                    tx.execute("UPDATE runner_head_delivery_refusals SET retry_at_ms=?2 WHERE agent_id=?1", params![agent, at])?;
                    tx.execute(
                        "INSERT OR REPLACE INTO inbox_claim_block(item_id,kind,retry_at_ms,created_at_ms)
                         SELECT i.item_id,'backoff',?2,?3 FROM inbox_item i JOIN inbox_attempt_member m USING(item_id)
                         WHERE m.attempt_id=?1 AND m.kept=1 AND i.state='pending'",
                        params![id, at, now],
                    )?;
                }
            }
            attempt::stamp_returned_with_outcome(&tx, id, now);
            tx.commit()?;
            Ok(report)
        })
    }

    /// Keep the refusal, retry deadline and keyed attention notice in the same
    /// transaction as the unsent receipt, so restart cannot split the condition.
    /// A permanent host refusal retires an invalid item or holds the session
    /// without a retry clock; other final refusal codes retain their backoff.
    pub fn inbox_runner_head_final_refusal(
        &self,
        id: &str,
        code: &str,
        message: &str,
        agent_wide: bool,
        now: i64,
        outside: Option<&str>,
        provider: Option<Thing>,
    ) -> Result<ReceiptReport, CoreStoreError> {
        self.with_inbox_writer("runner_head_final_refusal", |c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(attempt) = attempt::get_attempt(&tx, id)? else {
                return Ok(ReceiptReport::default());
            };
            let InboxTarget::Head(agent) = &attempt.target else {
                return Ok(ReceiptReport::default());
            };
            if attempt.adapter != RUNNER_HEAD_ADAPTER || attempt.phase != AttemptPhase::Sending {
                return Ok(ReceiptReport::default());
            }
            let items = tx.prepare("SELECT i.item_id FROM inbox_item i JOIN inbox_attempt_member m USING(item_id)
                WHERE m.attempt_id=?1 AND m.kept=1 AND i.attempt_id=?1 AND i.state='in_flight'")?
                .query_map([id], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            if items.is_empty() {
                return Ok(ReceiptReport::default());
            }
            let scope = if agent_wide { RefusalScope::Agent } else { RefusalScope::Item };
            let retry_at = head_delivery_refusals::refused(&tx, agent, code, outside, scope, now, provider)?;
            if code == "host_refused" {
                let report = if agent_wide {
                    let report = attempt::receipt_tx(&tx, id,
                        &ReceiptOutcome::Unsent(ReturnCause::Unblocked), now, "runner_head_host_refused")?;
                    tx.execute("UPDATE runner_head_delivery_refusals SET host_refused=1,retry_at_ms=NULL WHERE agent_id=?1", [agent])?;
                    report
                } else {
                    ReceiptReport { changed_items: attempt::retire_attempt_undeliverable_tx(&tx, id, code, message, now)?, stale_alarms: 0 }
                };
                attempt::stamp_returned_with_outcome(&tx, id, now);
                tx.commit_input()?;
                return Ok(report);
            }
            let mut item_retries = Vec::new();
            for item in &items {
                tx.execute("INSERT INTO inbox_target_refusal(item_id,code,reason,permanent,created_at_ms)
                    VALUES(?1,?2,?3,0,?4) ON CONFLICT(item_id) DO UPDATE SET
                     code=CASE WHEN inbox_target_refusal.code='session_released' THEN inbox_target_refusal.code ELSE excluded.code END,
                     reason=excluded.reason,created_at_ms=excluded.created_at_ms",
                    params![item, code, format!("{code}: {message}"), now])?;
                if !agent_wide {
                    let count: i64 = tx.query_row("INSERT INTO runner_head_item_refusals(item_id,consecutive_refusals)
                        VALUES(?1,1) ON CONFLICT(item_id) DO UPDATE SET consecutive_refusals=consecutive_refusals+1
                        RETURNING consecutive_refusals", [item], |row| row.get(0))?;
                    item_retries.push((item, now.saturating_add(head_delivery_refusals::backoff_ms(count))));
                }
            }
            let report = attempt::receipt_tx(&tx, id, &ReceiptOutcome::Unsent(ReturnCause::RetryAt {
                retry_at_ms: if agent_wide { retry_at } else { now.saturating_add(REFUSAL_RETRY_MS) },
            }), now, "runner_head_final_refusal")?;
            for (item, at) in item_retries {
                tx.execute("UPDATE inbox_claim_block SET retry_at_ms=?2 WHERE item_id=?1 AND kind='backoff'", params![item, at])?;
            }
            attempt::stamp_returned_with_outcome(&tx, id, now);
            tx.commit_input()?;
            Ok(report)
        })
    }
}
