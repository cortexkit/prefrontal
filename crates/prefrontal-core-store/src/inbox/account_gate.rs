use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use rusqlite::{Connection, OptionalExtension};
use serde_json::Value;

use super::{account_continuation::AccountContinuations, InboxItem, InboxTarget};
use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError};

fn enabled(bit: &AtomicBool) -> bool {
    bit.load(Ordering::Acquire)
}

pub(crate) fn register(c: &Connection, bit: &Arc<AtomicBool>) -> rusqlite::Result<()> {
    let bit = Arc::clone(bit);
    c.create_scalar_function(
        "inbox_account_gate_enabled",
        0,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
        move |_| Ok(enabled(&bit)),
    )
}

pub(super) fn enabled_on_writer(c: &Connection) -> rusqlite::Result<bool> {
    c.query_row("SELECT inbox_account_gate_enabled()", [], |r| r.get(0))
}

pub fn send_model(binding: &RunnerHeadBinding) -> &Value {
    crate::runner_head_typed::plan_model(&binding.plan, &binding.model)
}

pub fn wire_sends_no_model(harness: &str) -> bool {
    harness == "pi"
}

pub fn routing_model_pair(model: &Value) -> Option<(&str, &str)> {
    let provider = model.get("provider")?.as_str()?;
    let name = model.get("model")?.as_str()?;
    (!provider.trim().is_empty() && !name.trim().is_empty()).then_some((provider, name))
}

#[derive(Clone, Debug, PartialEq)]
struct TerminalWait {
    run: String,
    due: i64,
    supply_changed: Option<i64>,
    resets: Option<i64>,
    recorded_pair: Option<(String, String)>,
    recorded_provider: Option<String>,
    recorded_model: Option<Value>,
    session: Option<String>,
    plan: Option<String>,
    epoch: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
struct Refusal {
    retry: i64,
    epoch: i64,
    binding: String,
    model: String,
    prior_run: Option<String>,
}

/// Scheduling evidence, not account capacity. The claiming transaction must
/// load it anew after a Routing read and compare the entire snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct AccountWaitSnapshot {
    agent: String,
    epoch: i64,
    runner: String,
    harness: String,
    session: String,
    project_root: String,
    plan: String,
    selection: Value,
    terminal: Option<TerminalWait>,
    refusal: Option<Refusal>,
    retry: Option<i64>,
}

impl AccountWaitSnapshot {
    pub fn route(&self) -> Option<(&str, &str)> {
        routing_model_pair(&self.selection)
    }

    fn switched(&self) -> bool {
        self.route()
            .zip(
                self.terminal
                    .as_ref()
                    .and_then(|wait| wait.recorded_pair.as_ref()),
            )
            .is_some_and(|(current, (provider, model))| current != (provider, model))
    }

    pub fn due_at(&self) -> i64 {
        self.terminal
            .as_ref()
            .filter(|_| !self.switched())
            .map(|wait| wait.supply_changed.map_or(wait.due, |at| at.min(wait.due)))
            .into_iter()
            .chain(self.refusal.as_ref().map(|refusal| refusal.retry))
            .chain(self.retry)
            .max()
            .unwrap_or(i64::MIN)
    }

    /// The account's own reset while it lies after `now`. A head that changed its model waits for
    /// no account, and a wait that isn't cut short by an early check has no such moment.
    pub fn reset_ahead(&self, now: i64) -> Option<i64> {
        self.terminal
            .as_ref()
            .filter(|_| !self.switched())
            .and_then(|wait| wait.resets)
            .filter(|at| *at > now)
    }

    /// Whether Routing said during this wait that the providers and accounts it can use changed.
    pub fn supply_changed(&self) -> bool {
        self.terminal
            .as_ref()
            .is_some_and(|wait| wait.supply_changed.is_some())
    }

    pub fn refreshed_refusal_from(&self, old: &Self) -> bool {
        self.agent == old.agent
            && self.epoch == old.epoch
            && self.runner == old.runner
            && self.harness == old.harness
            && self.session == old.session
            && self.plan == old.plan
            && self.project_root == old.project_root
            && self.selection == old.selection
            && self.terminal == old.terminal
            && self.refusal.is_some()
            && self.refusal != old.refusal
    }
}

pub struct AccountHeadWait {
    pub snapshot: AccountWaitSnapshot,
    pub pending: Option<String>,
    pub outstanding: bool,
    pub unposted: bool,
    pub asleep: bool,
    pub moving: bool,
    pub hard_refused: bool,
    pub release: Option<String>,
    /// Routing has reported a block during this wait, perhaps to an earlier process. Not part of
    /// the snapshot, because noting it doesn't change what the head waits for.
    pub block_seen: bool,
    dnd_interval: Option<(i64, Option<i64>)>,
}

/// A claim must also remember whether Sleep allowed only exempt items when
/// the read began. Sleep does not change the account wait or its clocks.
#[derive(Clone, Debug, PartialEq)]
pub struct AccountCheckSnapshot {
    pub wait: AccountWaitSnapshot,
    asleep: bool,
    dnd_interval: Option<(i64, Option<i64>)>,
}

pub enum CheckedAttempt {
    Outstanding,
    NotDelivered,
    MayHaveDelivered,
}

impl AccountHeadWait {
    pub fn can_check(&self, now: i64) -> bool {
        !self.moving
            && !self.outstanding
            && !self.unposted
            && !self.hard_refused
            && self.snapshot.due_at() <= now
    }

    pub fn check_snapshot(&self) -> AccountCheckSnapshot {
        AccountCheckSnapshot {
            wait: self.snapshot.clone(),
            asleep: self.asleep,
            dnd_interval: self.dnd_interval,
        }
    }

    pub fn matches_check(&self, checked: &AccountCheckSnapshot) -> bool {
        self.snapshot == checked.wait
            && self.asleep == checked.asleep
            && self.dnd_interval == checked.dnd_interval
    }

    pub(super) fn permits(&self, checked: &AccountCheckSnapshot, now: i64) -> bool {
        self.can_check(now) && self.matches_check(checked)
    }
}

/// An early release does not rewrite a delivery clock or affect any peer's due time.
pub fn delivery_due_at(item: &InboxItem, wait: Option<&AccountHeadWait>) -> u64 {
    if early_due(&item.item_id, wait) {
        0
    } else {
        item.notice.deliver_after_ms.unwrap_or(0)
    }
}

/// Whether the continuation `item` may go out before its own delivery time, because the head
/// changed its model or Routing said that its supply changed. The wait's checks still decide.
pub(super) fn early_due(item: &str, wait: Option<&AccountHeadWait>) -> bool {
    wait.is_some_and(|wait| {
        wait.pending.as_deref() == Some(item)
            && (wait.snapshot.switched() || wait.snapshot.supply_changed())
    })
}

pub(super) fn load(c: &Connection, agent: &str) -> rusqlite::Result<Option<AccountHeadWait>> {
    let evidence = AccountContinuations::load(c, agent)?;
    let reserved = evidence
        .reservation()
        .filter(|wait| !wait.outage)
        .filter(|_| !evidence.reservation_receipt_exists() || evidence.matched_reservation());
    let refusal = c
        .prepare_cached(
            "SELECT retry_at_ms,host_refused,account_retry_at_ms,account_epoch,
                account_binding_json,account_model_json,account_prior_run
         FROM runner_head_delivery_refusals WHERE agent_id=?1",
        )?
        .query_row([agent], |r| {
            Ok((
                r.get::<_, Option<i64>>(0)?,
                r.get::<_, bool>(1)?,
                r.get::<_, Option<i64>>(2)?
                    .zip(r.get::<_, Option<i64>>(3)?)
                    .zip(
                        r.get::<_, Option<String>>(4)?
                            .zip(r.get::<_, Option<String>>(5)?),
                    )
                    .map(|((retry, epoch), (binding, model))| {
                        Ok::<_, rusqlite::Error>(Refusal {
                            retry,
                            epoch,
                            binding,
                            model,
                            prior_run: r.get(6)?,
                        })
                    })
                    .transpose()?,
            ))
        })
        .optional()?;
    let (retry, hard_refused, refusal) = refusal.unwrap_or_default();
    if reserved.is_none() && refusal.is_none() {
        return Ok(None);
    }
    let Some((epoch, runner, harness, session, project_root, plan, plan_json, initial)) = c
        .prepare_cached(
            "SELECT a.residence_epoch,b.runner_module,b.harness,b.native_session,b.project_root,
                b.plan_identity,b.plan_json,b.model_json
         FROM runner_head_binding b JOIN agent a USING(agent_id)
         WHERE b.agent_id=?1 AND a.terminal_reason IS NULL",
        )?
        .query_row([agent], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
            ))
        })
        .optional()?
    else {
        return Ok(None);
    };
    let unposted = reserved.is_some() && !evidence.reservation_receipt_exists();
    let modelless = wire_sends_no_model(&harness);
    if modelless && !unposted {
        return Ok(None);
    }
    let selection = serde_json::from_str::<Value>(&plan_json)
        .ok()
        .map_or(Value::Null, |plan| {
            let initial = serde_json::from_str(&initial).unwrap_or_default();
            crate::runner_head_typed::plan_model(&plan, &initial).clone()
        });
    let refusal = refusal.filter(|refusal| {
        let binding = serde_json::from_str::<Value>(&refusal.binding).unwrap_or_default();
        !modelless
            && refusal.epoch == epoch
            && binding["session"] == session
            && binding["runner_module"] == runner
            && binding["harness"] == harness
            && binding["project_root"] == project_root
            && (routing_model_pair(&selection).is_none()
                || serde_json::from_str::<Value>(&refusal.model)
                    .is_ok_and(|model| model == selection))
    });
    let terminal = reserved.map(|wait| TerminalWait {
        run: wait.run_id.clone(),
        due: wait.due_at_ms,
        supply_changed: wait.supply_changed_at_ms,
        // A check that Routing's notice brings forward comes before the time stored for this
        // wait, which then counts as the account's reset.
        resets: wait
            .account_resets_at_ms
            .or(wait.supply_changed_at_ms.map(|_| wait.due_at_ms)),
        recorded_provider: wait.provider.clone(),
        recorded_model: wait.model.clone(),
        recorded_pair: wait
            .provider
            .as_ref()
            .zip(wait.model.as_ref().and_then(routing_model_pair))
            .filter(|(provider, pair)| provider.as_str() == pair.0)
            .filter(|_| {
                wait.plan_identity.is_some()
                    && wait.native_session.as_deref() == Some(session.as_str())
                    && wait.residence_epoch == Some(epoch)
            })
            .map(|(provider, (_, name))| (provider.clone(), name.to_owned())),
        session: wait.native_session.clone(),
        plan: wait.plan_identity.clone(),
        epoch: wait.residence_epoch,
    });
    if terminal.is_none() && refusal.is_none() {
        return Ok(None);
    }
    let target = InboxTarget::Head(agent.to_owned());
    let asleep = c
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer
         WHERE (agent_id='' OR agent_id=?1) AND layer<>'move_hold')",
        )?
        .query_row([agent], |r| r.get(0))?;
    // The existing interval also detects Sleep starting and ending while the
    // reader was away, even if both endpoints look awake.
    let dnd_interval = c
        .prepare_cached(
            "SELECT episode_id,ended_at_ms FROM inbox_dnd_interval WHERE agent_id=?1
         ORDER BY started_at_ms DESC,ended_at_ms DESC,episode_id DESC LIMIT 1",
        )?
        .query_row([agent], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let pending = evidence.pending_claimable().map(str::to_owned);
    let release = pending
        .as_deref()
        .map(|id| {
            c.prepare_cached(
        "SELECT r.release_id FROM inbox_release_member m JOIN inbox_release r USING(release_id)
         WHERE m.item_id=?1 AND r.state IN ('pending','in_flight')"
    )?.query_row([id], |r| r.get(0)).optional()
        })
        .transpose()?
        .flatten();
    Ok(Some(AccountHeadWait {
        snapshot: AccountWaitSnapshot {
            agent: agent.to_owned(),
            epoch,
            runner,
            harness,
            session,
            project_root,
            plan,
            selection,
            terminal,
            refusal,
            retry,
        },
        pending,
        release,
        outstanding: evidence.outstanding().is_some(),
        unposted,
        asleep,
        moving: super::claim::move_hold_active(c, &target)?,
        hard_refused,
        block_seen: reserved.is_some_and(|wait| wait.routing_block_seen),
        dnd_interval,
    }))
}

impl AlfonsoCoreStore {
    pub fn enable_inbox_account_gate(&self) {
        self.inbox_account_gate.store(true, Ordering::Release);
    }

    pub fn inbox_account_gate_enabled(&self) -> bool {
        enabled(&self.inbox_account_gate)
    }

    pub fn inbox_account_wait(
        &self,
        target: &InboxTarget,
    ) -> Result<Option<AccountHeadWait>, CoreStoreError> {
        let InboxTarget::Head(agent) = target else {
            return Ok(None);
        };
        if !self.inbox_account_gate_enabled() {
            return Ok(None);
        }
        self.with_inbox_reader("account_wait", |c| {
            if !c.is_autocommit() {
                return load(c, agent);
            }
            let tx = c.unchecked_transaction()?;
            let result = load(&tx, agent)?;
            tx.commit()?;
            Ok(result)
        })
    }

    /// Remember with the head's wait that Routing has reported a block during it. A wait that
    /// ended meanwhile is left alone.
    pub fn inbox_note_account_block(
        &self,
        agent: &str,
        wait: &AccountWaitSnapshot,
    ) -> Result<(), CoreStoreError> {
        let Some(terminal) = &wait.terminal else {
            return Ok(());
        };
        self.with_conn(|c| {
            c.execute(
                "UPDATE runner_head_observation SET observation_json=json_set(observation_json,
                    '$.account_wait_continuation.routing_block_seen',json('true'))
                 WHERE agent_id=?1
                   AND json_extract(observation_json,'$.account_wait_continuation.run_id')=?2",
                [agent, terminal.run.as_str()],
            )?;
            Ok(())
        })
    }

    pub fn inbox_checked_account_attempt(
        &self,
        id: &str,
    ) -> Result<CheckedAttempt, CoreStoreError> {
        self.with_inbox_reader("checked_account_attempt", |c| {
            let Some((phase, started)) = c
                .prepare_cached(
                    "SELECT phase,sending_at_ms IS NOT NULL FROM inbox_attempt WHERE attempt_id=?1",
                )?
                .query_row([id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))
                .optional()?
            else {
                return Ok(CheckedAttempt::MayHaveDelivered);
            };
            if matches!(phase.as_str(), "claimed" | "ready" | "sending") {
                return Ok(CheckedAttempt::Outstanding);
            }
            if !started {
                return Ok(CheckedAttempt::NotDelivered);
            }
            let (unknown, landed): (bool, bool) = c.prepare_cached(
                "SELECT COALESCE(MAX(i.state='unconfirmed'),0),COALESCE(MAX(i.state='landed'),0)
                 FROM inbox_attempt_member m JOIN inbox_item i USING(item_id)
                 WHERE m.attempt_id=?1 AND m.kept=1 AND i.attempt_id=?1"
            )?.query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))?;
            Ok(if unknown {
                CheckedAttempt::Outstanding
            } else if landed {
                CheckedAttempt::MayHaveDelivered
            } else {
                CheckedAttempt::NotDelivered
            })
        })
    }
}
