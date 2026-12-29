//! The prompt that lets a head go on after a restart cut its turn off.
//!
//! The runner-head observation reserves the prompt for one run and the inbox
//! holds it. A head needs the prompt only if nothing else starts its next turn,
//! and items arrive while it waits, so each claim decides that again: a newer
//! run ends the prompt, and an item that is about to start a turn holds it back.
//! It is held back rather than ended because that item can still be withdrawn
//! or refused, and then the prompt is the only thing left that wakes the head.

use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::{claim, fold, load_item, runner_head_queue, InboxItem, InboxTarget};
use crate::runner_head::RunnerHeadObservation;
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const FAMILY: &str = "runner_head_restart_cut";

/// A turn that ended longer ago than this gets no prompt. It outlasts a computer
/// that is off over a holiday, and is as long as Model Runner itself resumes a
/// paused turn. Time the head spent on hold does not count: the prompt waits until
/// the hold ends.
pub const MAX_AGE_MS: i64 = 14 * 24 * 60 * 60_000;

/// The migration whose recorded time separates turns from before core sent
/// these prompts, which get none, from later ones.
pub(crate) const NAMESPACE: &str = "runner_head_restart_prompt";

/// The families whose prompt starts a turn only if nothing else does.
pub(crate) fn starts_only_an_idle_head(family: &str) -> bool {
    matches!(family, FAMILY | super::safety_filter::FAMILY)
}

pub fn key(native_session: &str, run: &str) -> String {
    format!("restart-cut:{native_session}:{run}")
}

/// A head has at most this many prompts in a row without a completed turn.
/// If the turn itself brings the runner down, another prompt would do it again.
pub const PROMPT_LIMIT: usize = 2;

/// How long another delivery may take to start a turn before the prompt goes
/// out anyway. An item that is stuck must not keep the head asleep.
const OTHER_WAKE_GRACE_MS: i64 = runner_head_queue::ORDINARY_QUEUE_GRACE_MS;

const HEAD_SQL: &str = "SELECT b.harness,b.native_session,o.observation_json
    FROM runner_head_binding b JOIN agent a USING(agent_id)
    JOIN runner_head_observation o USING(agent_id)
    WHERE b.agent_id=?1 AND a.terminal_reason IS NULL AND b.harness=a.residence_harness
      AND json_extract(a.residence_address_json,'$.session')=b.native_session";

/// The newest sign that a send to the head is under way or that the runner
/// still holds it.
const UNDER_WAY_SQL: &str = "SELECT max(max(coalesce(a.last_report_ms,0),coalesce(a.sending_at_ms,0),
        coalesce(a.created_at_ms,i.created_at_ms)))
    FROM inbox_item i INDEXED BY inbox_item_due LEFT JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
    WHERE i.target_kind='head' AND i.target_id=?1 AND i.state IN ('in_flight','unconfirmed')
      AND i.item_id<>?2";

const READY_SQL: &str = "SELECT i.item_id FROM inbox_item i INDEXED BY inbox_item_due
    LEFT JOIN inbox_claim_block b ON b.item_id=i.item_id
    WHERE i.target_kind='head' AND i.target_id=?1 AND i.state='pending' AND i.attention='wake'
      AND i.deliver_after_ms<=?2 AND i.family NOT IN (?3,?4)
      AND max(i.created_at_ms,i.deliver_after_ms,?5)>?2-?6
      AND NOT EXISTS(SELECT 1 FROM inbox_target_refusal r WHERE r.item_id=i.item_id AND r.permanent=1)
      AND (b.item_id IS NULL OR b.kind NOT IN ('capability','target_session_missing','backoff')
           OR (b.kind='backoff' AND b.retry_at_ms<=?2+?6))
    ORDER BY i.insert_seq";

/// Withdrawing goes through the receipt, which names the one item the
/// reservation posted.
const RESERVED_SQL: &str = "SELECT i.item_id FROM inbox_receipt r JOIN inbox_item i USING(item_id)
    WHERE r.principal='core' AND r.delegated_source=?1 AND r.target_kind='head'
      AND r.target_id=?2 AND r.idempotency_key=?3";

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Admission {
    Send,
    /// Something else is about to start a turn. The time, when there is one, is
    /// when to look again even if nothing changes.
    Wait(Option<i64>),
    TooOld,
}

/// Whether the prompt still belongs to the head's last run: the head has not
/// started another, and still lives in the session that run was cut in.
pub(super) fn current(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    let InboxTarget::Head(head) = &item.target else {
        return Ok(false);
    };
    let Some((harness, session, observation)) = c
        .prepare_cached(HEAD_SQL)?
        .query_row([head], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .optional()?
    else {
        return Ok(false);
    };
    let Ok(reading) = serde_json::from_str::<RunnerHeadObservation>(&observation) else {
        return Ok(false);
    };
    let run = item.source["run_id"].as_str();
    Ok(run.is_some()
        && item.source["harness"].as_str() == Some(&harness)
        && item.source["native_session"].as_str() == Some(&session)
        && reading
            .latest_started_run
            .as_deref()
            .is_none_or(|started| Some(started) == run)
        && reading
            .restart_cuts
            .as_ref()
            .and_then(|cuts| cuts.prompted.last())
            .is_some_and(|cut| Some(cut.run_id.as_str()) == run))
}

/// Decide whether a prompt that is still [`current`] may go out at `now`.
pub(super) fn admission(
    c: &Connection,
    item: &InboxItem,
    user_input: bool,
    ride_only: &[String],
    now: i64,
) -> rusqlite::Result<Admission> {
    let InboxTarget::Head(head) = &item.target else {
        return Ok(Admission::TooOld);
    };
    let (held, hold_ended): (bool, Option<i64>) = c
        .prepare_cached(
            "SELECT coalesce(max(ended_at_ms IS NULL),0),max(ended_at_ms)
             FROM inbox_dnd_interval WHERE agent_id=?1",
        )?
        .query_row([head], |r| Ok((r.get(0)?, r.get(1)?)))?;
    if held {
        return Ok(Admission::Wait(None));
    }
    let hold_ended = hold_ended.unwrap_or(i64::MIN);
    let last_active = item.source["active_at_ms"].as_i64().unwrap_or(i64::MIN);
    if now.saturating_sub(last_active.max(hold_ended)) > MAX_AGE_MS {
        return Ok(Admission::TooOld);
    }
    if user_input || runner_head_queue::is_busy(c, &item.target)? {
        return Ok(Admission::Wait(None));
    }
    // An item from before the cut gets the whole grace too: the runner has to
    // come back before it can report or start what it still holds.
    let since = item.created_at_ms.max(hold_ended);
    let under_way: Option<i64> = c
        .prepare_cached(UNDER_WAY_SQL)?
        .query_row(params![head, item.item_id], |r| r.get(0))?;
    if let Some(at) = under_way {
        let until = at.max(since).saturating_add(OTHER_WAKE_GRACE_MS);
        if until > now {
            return Ok(Admission::Wait(Some(until)));
        }
    }
    let ready = c
        .prepare_cached(READY_SQL)?
        .query_map(
            params![
                head,
                now,
                item.family,
                super::account_continuation::FAMILY,
                since,
                OTHER_WAKE_GRACE_MS
            ],
            |r| r.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ready {
        let Some(other) = load_item(c, &id)? else {
            continue;
        };
        if !ride_only.contains(&id)
            && !super::read::read_satisfies_delivery(&other)
            && !super::dnd::expiry_passed(c, &other, now, None)?
            && claim::current(c, &other)?
            && fold::settled_reason(c, &other)?.is_none()
        {
            let until = other
                .created_at_ms
                .max(i64::try_from(other.notice.deliver_after_ms.unwrap_or(0)).unwrap_or(i64::MAX))
                .max(since)
                .saturating_add(OTHER_WAKE_GRACE_MS);
            return Ok(Admission::Wait(Some(until)));
        }
    }
    Ok(Admission::Send)
}

/// The head left this computer. Its session stayed behind, so a prompt for that
/// session must neither wait here nor be handed to the new computer.
pub(crate) fn retire_head(tx: &Transaction<'_>, head: &str, now: i64) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE inbox_item INDEXED BY inbox_item_due
         SET state='retired',retired_reason='obsolete',terminal_at_ms=?2
         WHERE target_kind='head' AND target_id=?1 AND state='pending' AND family IN (?3,?4)",
        params![head, now, FAMILY, super::safety_filter::FAMILY],
    )
}

impl AlfonsoCoreStore {
    /// The moment this computer first ran a core that prompts heads after a
    /// restart, in Unix milliseconds. Turns that ended earlier get no prompt.
    pub fn restart_prompts_since_ms(&self) -> Result<i64, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT applied_at_unix*1000 FROM cortexkit_schema_version
                 WHERE namespace=?1 AND version=1",
                [NAMESPACE],
                |r| r.get(0),
            )
        })
    }

    /// Withdraw the prompt for `run` because the head started another turn.
    /// Returns whether the prompt never reached the head, so a prompt that
    /// something else made unnecessary is not counted as one the head had.
    pub fn inbox_withdraw_restart_prompt(
        &self,
        agent: &str,
        native_session: &str,
        run: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.inbox_withdraw_turn_prompt(FAMILY, agent, &key(native_session, run), now)
    }

    /// Withdraw the prompt of `family` that was reserved under `key`, if the head hasn't got it.
    pub(super) fn inbox_withdraw_turn_prompt(
        &self,
        family: &str,
        agent: &str,
        key: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("withdraw_turn_prompt", |c| {
            let tx: Transaction<'_> =
                Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(id) = tx
                .prepare_cached(RESERVED_SQL)?
                .query_row(params![family, agent, key], |r| r.get::<_, String>(0))
                .optional()?
            else {
                return Ok(false);
            };
            let Some(item) = load_item(&tx, &id)? else {
                return Ok(false);
            };
            if item.state == ItemState::Pending {
                crate::agent_move::refuse_kept_item(&tx, &id)?;
                if crate::agent_move::protected_item(&tx, &id)? {
                    return Err(crate::StoreRefusal::AgentMoveFrozen.error());
                }
                super::attempt::retire(&tx, &item, "withdrawn", now)?;
                tx.commit()?;
                return Ok(true);
            }
            Ok(item.state == ItemState::Retired)
        })
    }
}

#[cfg(test)]
mod tests;
