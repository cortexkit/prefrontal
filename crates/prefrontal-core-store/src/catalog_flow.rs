//! Prefrontal's per-agent catalog flow identity and durable intent for Basal.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, TransactionBehavior};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::agent_configuration::{AgentConfigurationError, ConfigurationOutcome};
use crate::{catalog_plan, catalog_reconcile, AlfonsoCoreStore, CoreStoreError};

mod ability;
pub(crate) mod builtin_supersede;
mod intent;
mod legacy;
mod observation;
mod stop;
mod template_check;
pub use ability::AbilityFlow;
pub(crate) use intent::change_pending;
pub use intent::{TurnOn, TurnOnOutcome};
pub(crate) use legacy::{catalog_pairs, mark_legacy_flow_rewrite_handled, rewrite_legacy_flows};
pub use observation::{CopyChanged, Statuses};
pub use stop::says_not_now;
pub(crate) use template_check::record_skipped_template;
pub use template_check::{Claim, FlowTemplates};

/// Store inputs that can change the follower's roster, selection, or eligibility.
pub const INPUT_TABLES: &[&str] = &[
    "swe_head_catalog_rollout",
    "agent_catalog_flow_desired",
    "agent_ability_flow",
    "agent_configuration",
    "agent_configuration_item",
    "private_persona_pin",
    "persona_active_revision",
    "agent_legacy_flow_rewrite",
    "entorhinal_residence",
    "inbox_move_hold_claim",
    "agent_identity_replica_agent",
    "agent_runtime",
    "agent_move_freeze",
    "agent_move_incoming",
    "agent_move_incoming_fence",
    "agent_move_tombstone",
    "catalog_use_freezing",
    "agent_catalog_hire_fence",
    "catalog_hire_unfinished",
    "hire_requests",
];

pub fn mapped_id(name: &str) -> Option<String> {
    let (scope, tail) = name.strip_prefix('@')?.split_once('/')?;
    fn part(value: &str, max: usize) -> bool {
        value.len() <= max
            && value.split('-').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            })
    }
    if !part(scope, 39) || !part(tail, 64) {
        return None;
    }
    let short = format!("{scope}--{tail}");
    Some(if short.len() <= 46 {
        short
    } else {
        format!(
            "{}_{}",
            &short[..29],
            &format!("{:x}", Sha256::digest(name.as_bytes()))[..16]
        )
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Need {
    Mandatory,
    Recommended,
    Optional,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ListedFlow {
    pub package: String,
    pub need: Need,
}

pub(crate) fn revision_flows(payload_json: &str) -> rusqlite::Result<Vec<ListedFlow>> {
    #[derive(Deserialize)]
    struct Payload {
        #[serde(default)]
        manifest: Manifest,
    }
    #[derive(Default, Deserialize)]
    struct Manifest {
        #[serde(default)]
        catalog_flows: Vec<ListedFlow>,
    }
    serde_json::from_str::<Payload>(payload_json)
        .map(|payload| payload.manifest.catalog_flows)
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Pending,
    Ensured,
    Declined,
    NotInstalled,
}

impl State {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Ensured => "ensured",
            Self::Declined => "declined",
            Self::NotInstalled => "not_installed",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Answer {
    State(State, Option<String>, Option<u64>),
    Refused {
        code: String,
        causes: Option<serde_json::Value>,
    },
    Removed(Option<u64>),
    Superseded {
        current: i64,
    },
}

impl Answer {
    pub fn refused(code: impl Into<String>) -> Self {
        Self::Refused {
            code: code.into(),
            causes: None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Send {
    pub agent_id: String,
    pub package: String,
    pub generation: i64,
    pub ensure: bool,
    pub require_covered: bool,
    pub rollout_cleanup: bool,
    attempt: i64,
    event_seq: Option<i64>,
    fallback_persona: String,
}

#[derive(Debug, Default)]
pub struct Status {
    pub state: Option<String>,
    pub card_id: Option<String>,
    pub error: Option<String>,
    pub ensure_absent: bool,
    /// Basal serves this flow only as a template, so no copy of it runs.
    pub template: bool,
    /// The copy should stop, and Basal hasn't confirmed that it did.
    pub stopping: bool,
}

pub struct FlowSelection<'a> {
    pub agent: &'a str,
    pub inputs: &'a catalog_plan::Inputs,
    pub projection: u64,
    /// None means the configured persona has not been served yet.
    pub listed: Option<&'a [ListedFlow]>,
    pub fallback_persona: &'a str,
}

#[derive(Debug)]
struct Desired {
    package: String,
    desired: String,
    generation: i64,
    answered: bool,
    attempt: i64,
    event_seq: Option<i64>,
    pending: Option<String>,
    status: Status,
}

fn desired(c: &Connection, agent: &str) -> rusqlite::Result<BTreeMap<String, Desired>> {
    let mut stmt = c.prepare_cached(
        "SELECT package,desired,generation,answered,attempt,last_event_seq,pending_request_key,
                last_state,last_card_id,last_error_code
         FROM agent_catalog_flow_desired WHERE agent_id=?1",
    )?;
    let rows = stmt.query_map([agent], |r| {
        let package: String = r.get(0)?;
        let target: String = r.get(1)?;
        Ok((
            package.clone(),
            Desired {
                package,
                desired: target.clone(),
                generation: r.get(2)?,
                answered: r.get(3)?,
                attempt: r.get(4)?,
                event_seq: r.get(5)?,
                pending: r.get(6)?,
                status: Status {
                    state: r.get(7)?,
                    card_id: r.get(8)?,
                    error: r.get(9)?,
                    ensure_absent: target == "absent",
                    template: false,
                    stopping: false,
                },
            },
        ))
    })?;
    rows.collect()
}

fn choices(c: &Connection, agent: &str) -> rusqlite::Result<BTreeMap<String, bool>> {
    let mut stmt = c.prepare_cached(
        "SELECT item_id,checked FROM agent_configuration_item
         WHERE agent_id=?1 AND kind='flow' AND item_id LIKE '@%/%'",
    )?;
    let rows = stmt.query_map([agent], |r| Ok((r.get::<_, String>(0)?, r.get(1)?)))?;
    let mut choices = BTreeMap::new();
    for row in rows {
        let (package, checked) = row?;
        if mapped_id(&package).is_some() {
            choices.insert(package, checked);
        }
    }
    Ok(choices)
}

/// What decides whether each package runs for one Fonso. The claim's read-only
/// look and its write both build it here, so they can't see different sources.
struct Wanted {
    needs: BTreeMap<String, Need>,
    choices: BTreeMap<String, bool>,
}

fn wanted(c: &Connection, agent: &str, listed: &[ListedFlow]) -> rusqlite::Result<Wanted> {
    let mut needs: BTreeMap<_, _> = listed
        .iter()
        .map(|flow| (flow.package.clone(), flow.need))
        .collect();
    let mut choices = choices(c, agent)?;
    for package in ability::flows(c, agent)?.into_keys() {
        // The person decides this one on the ability page. A saved choice stays
        // stored and counts again once the ability is off.
        choices.remove(&package);
        needs.insert(package, Need::Mandatory);
    }
    Ok(Wanted { needs, choices })
}

pub(crate) fn transition(
    c: &Connection,
    agent: &str,
    package: &str,
    target: &str,
) -> rusqlite::Result<()> {
    let mapped = mapped_id(package).ok_or(rusqlite::Error::InvalidQuery)?;
    c.execute(
        "INSERT INTO agent_catalog_flow_desired(agent_id,package,desired,generation,answered)
         VALUES (?1,?2,?3,1+coalesce((SELECT generation FROM flow_instance WHERE agent_id=?1 AND package=?4),0),0)
         ON CONFLICT(agent_id,package) DO UPDATE SET desired=excluded.desired,
         generation=1+max(agent_catalog_flow_desired.generation,excluded.generation-1),
         answered=0,last_state=NULL,last_card_id=NULL,last_error_code=NULL",
        params![agent, package, target, mapped],
    )?;
    Ok(())
}

pub(crate) fn reconcile(
    c: &Connection,
    agent: &str,
    listed: &[ListedFlow],
    rebuild: bool,
) -> rusqlite::Result<()> {
    if catalog_reconcile::is_staged_swe_head_rollout(c, agent)?
        || catalog_reconcile::is_withdrawing_swe_head_rollout(c, agent)?
    {
        return Ok(());
    }
    let wanted = wanted(c, agent, listed)?;
    let rows = desired(c, agent)?;
    for (package, change) in reconciliation(&wanted, &rows, rebuild) {
        match change {
            Change::Transition(target) => transition(c, agent, package, target)?,
            Change::Reopen => {
                c.execute("UPDATE agent_catalog_flow_desired SET answered=0 WHERE agent_id=?1 AND package=?2", params![agent, package])?;
            }
            Change::ClearAbsence => {
                c.execute(
                    "UPDATE agent_catalog_flow_desired SET desired='off',answered=1,last_state=NULL,
                     last_card_id=NULL,last_error_code=NULL WHERE agent_id=?1 AND package=?2", params![agent, package],
                )?;
            }
        }
    }
    Ok(())
}

pub(crate) fn settle_staged_rollout_flow(
    c: &Connection,
    agent: &str,
    flow: &catalog_reconcile::RolloutFlow,
    seq: Option<u64>,
) -> rusqlite::Result<bool> {
    let mapped = mapped_id(&flow.package).ok_or(rusqlite::Error::InvalidQuery)?;
    if let Some(seq) = seq {
        if observation::has_newer(c, agent, &mapped, seq)? {
            return Ok(false);
        }
    }
    observation::record(c, agent, &mapped, seq, Some(State::Ensured), None)?;
    Ok(c.execute(
        "UPDATE agent_catalog_flow_desired SET answered=1,last_state='ensured',attempt=max(attempt,1)
         WHERE agent_id=?1 AND package=?2 AND generation=?3 AND desired='on'
           AND pending_request_key IS NULL",
        params![agent, flow.package, flow.generation],
    )? == 1)
}

pub(crate) fn withdraw_staged_rollout_flows(
    c: &Connection,
    agent: &str,
    tracked: bool,
    refusal: Option<&catalog_reconcile::RolloutEnsureRefusal<'_>>,
) -> rusqlite::Result<()> {
    let choices = choices(c, agent)?;
    let abilities = ability::flows(c, agent)?;
    for (package, row) in desired(c, agent)? {
        // Removing a copy loses what it remembers, so keep one that an ability
        // or the person still wants.
        if row.desired == "on"
            && row.pending.is_none()
            && choices.get(&package) != Some(&true)
            && !abilities.contains_key(&package)
        {
            let refused = refusal
                .filter(|r| r.flow.package == package && r.flow.generation == row.generation);
            if refused.is_some() || (tracked && row.attempt == 0) {
                // Basal didn't change this copy. A remove could cancel an
                // intent or card left by an earlier ensure without require_covered.
                let generation = row
                    .generation
                    .max(refused.and_then(|r| r.generation_floor).unwrap_or(0));
                c.execute(
                    "UPDATE agent_catalog_flow_desired SET desired='off',answered=1,generation=?3,attempt=0
                     WHERE agent_id=?1 AND package=?2",
                    params![agent, package, generation],
                )?;
            } else {
                transition(c, agent, &package, "off")?;
            }
        }
    }
    Ok(())
}

enum Change {
    Transition(&'static str),
    /// Mark the row unanswered without changing its target or generation. An
    /// `on` row is sent again. An `absent` row is decided by the next claim,
    /// which knows whether Basal serves the flow only as a template.
    Reopen,
    ClearAbsence,
}

fn reconciliation<'a>(
    wanted: &'a Wanted,
    rows: &'a BTreeMap<String, Desired>,
    rebuild: bool,
) -> impl Iterator<Item = (&'a str, Change)> {
    let Wanted { needs, choices } = wanted;
    let packages: BTreeSet<_> = needs
        .keys()
        .chain(choices.keys())
        .chain(rows.keys())
        .map(String::as_str)
        .collect();
    packages.into_iter().filter_map(move |package| {
        let row = rows.get(package);
        if row.is_some_and(|row| row.pending.is_some()) {
            return None;
        }
        let choice = choices.get(package).copied();
        let need = needs.get(package).copied();
        let on = need == Some(Need::Mandatory) || choice.unwrap_or(need == Some(Need::Recommended));
        let default_on = choice.is_none() && on;
        let old = row.map(|row| row.desired.as_str());
        let change = if on {
            // An absent default is retried only at rebuild, not on each sweep.
            let reopened = row.is_some_and(|row| !row.answered);
            if old.is_none() || old == Some("off") {
                Change::Transition("on")
            } else if old == Some("absent") {
                if choice == Some(true) || (choice.is_some() && (rebuild || reopened)) {
                    Change::Transition("on")
                } else if default_on && rebuild && !reopened {
                    Change::Reopen
                } else {
                    return None;
                }
            } else if rebuild
                && row.is_some_and(|row| {
                    row.desired == "on"
                        && row.answered
                        // Only replay generations that this store actually sent.
                        && row.attempt > 0
                        && (default_on
                            || row.status.state.as_deref() == Some("pending")
                            || row.status.error.is_some())
                })
            {
                Change::Reopen
            } else {
                return None;
            }
        } else if old == Some("on") || (old.is_none() && choice == Some(false)) {
            Change::Transition("off")
        } else if old == Some("absent") && (choice == Some(false) || need.is_none()) {
            // Basal has no copy to remove, but an explicitly unchecked item
            // no longer shows the result of its last ensure.
            Change::ClearAbsence
        } else {
            return None;
        };
        Some((package, change))
    })
}

pub(crate) fn rewrite_listed_flows(
    c: &Connection,
    agent: &str,
    listed: &[ListedFlow],
) -> rusqlite::Result<bool> {
    let mapped: Vec<_> = listed
        .iter()
        .filter_map(|flow| Some((mapped_id(&flow.package)?, flow.package.as_str())))
        .collect();
    let names: Vec<_> = mapped
        .iter()
        .map(|(id, package)| (id.as_str(), *package))
        .collect();
    rewrite_legacy_flows(c, agent, &names)
}

fn eligible(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    Ok(catalog_reconcile::reconcile_here(c, agent)?
        && !catalog_reconcile::hire_in_progress(c, agent)?
        && c.query_row(
            "SELECT EXISTS(SELECT 1 FROM entorhinal_residence e JOIN agent a USING(agent_id)
             WHERE e.agent_id=?1 AND e.status='held_here' AND coalesce(e.moving,0)=0
               AND a.terminal_reason IS NULL)",
            [agent],
            |r| r.get::<_, bool>(0),
        )?)
}

fn selection_is_current(
    c: &Connection,
    input: &FlowSelection<'_>,
    projection: u64,
) -> rusqlite::Result<bool> {
    Ok(projection & 1 == 0
        && projection == input.projection
        && eligible(c, input.agent)?
        && !catalog_reconcile::is_staged_swe_head_rollout(c, input.agent)?
        && catalog_plan::inputs(c, input.agent)? == *input.inputs)
}

fn can_send(row: &Desired, ensure_allowed: bool, skip: &BTreeMap<String, i64>) -> bool {
    !row.answered
        && skip.get(&row.package) != Some(&row.generation)
        && match row.desired.as_str() {
            "off" => true,
            "on" => ensure_allowed,
            _ => false,
        }
}

/// What a claim would do, decided without taking the writer.
#[derive(Debug, PartialEq, Eq)]
enum ClaimWork {
    Nothing,
    ReadTemplates,
    Write,
}

fn claim_work(
    c: &Connection,
    input: &FlowSelection<'_>,
    skip: &BTreeMap<String, i64>,
    templates: FlowTemplates<'_>,
    ensure_held: bool,
) -> rusqlite::Result<ClaimWork> {
    let rows = desired(c, input.agent)?;
    let write = |write| {
        if write {
            ClaimWork::Write
        } else {
            ClaimWork::Nothing
        }
    };
    if catalog_reconcile::is_withdrawing_swe_head_rollout(c, input.agent)? {
        return Ok(write(
            rows.values()
                .any(|row| row.desired == "off" && can_send(row, false, skip)),
        ));
    }
    let Some(listed) = input.listed else {
        return Ok(write(rows.values().any(|row| can_send(row, false, skip))));
    };
    let wanted = wanted(c, input.agent, listed)?;
    if ensure_held {
        // Claiming a held ensure would update the attempt and wake the sender again.
        return Ok(write(
            rows.values().any(|row| can_send(row, false, skip))
                || reconciliation(&wanted, &rows, false)
                    .any(|(_, change)| matches!(change, Change::Transition("off"))),
        ));
    }
    if !legacy::rewrite_recorded(c, input.agent)?
        || reconciliation(&wanted, &rows, false).next().is_some()
    {
        return Ok(ClaimWork::Write);
    }
    let checks = template_check::due(c, input.agent, &wanted, &rows, skip)?;
    Ok(
        if checks.iter().any(|check| !check.waits(templates))
            || rows.values().any(|row| {
                can_send(row, true, skip)
                    && !checks.iter().any(|check| check.package == row.package)
            })
        {
            ClaimWork::Write
        } else if checks.is_empty() {
            ClaimWork::Nothing
        } else {
            ClaimWork::ReadTemplates
        },
    )
}

impl AlfonsoCoreStore {
    pub fn catalog_flow_agents(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            // A private persona can require a flow even if its only desired row is off.
            let mut stmt = c.prepare_cached(
                "SELECT DISTINCT e.agent_id FROM entorhinal_residence e
                 JOIN agent a USING(agent_id) WHERE e.status='held_here' AND coalesce(e.moving,0)=0
                 AND a.terminal_reason IS NULL AND (EXISTS(SELECT 1 FROM agent_configuration ac
                  WHERE ac.agent_id=e.agent_id AND ac.autonomy_only=0 AND ac.persona_id LIKE '@%/%')
                  OR EXISTS(SELECT 1 FROM private_persona_pin p WHERE p.agent_id=e.agent_id)
                 OR EXISTS(SELECT 1 FROM agent_configuration_item i WHERE i.agent_id=e.agent_id
                           AND i.kind='flow' AND i.item_id LIKE '@%/%')
                 OR EXISTS(SELECT 1 FROM agent_ability_flow f WHERE f.agent_id=e.agent_id)
                 OR EXISTS(SELECT 1 FROM agent_catalog_flow_desired d
                 WHERE d.agent_id=e.agent_id AND (d.answered=0 OR d.desired='on')))",
            )?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
    }

    pub fn catalog_flow_status(&self, agent: &str) -> Result<Statuses, CoreStoreError> {
        self.with_read(|c| observation::statuses(c, agent))
    }

    /// Claim the next send without asking which flows Basal serves only as
    /// templates, so every automatic ensure that is due is sent.
    pub fn claim_catalog_flow(
        &self,
        input: &FlowSelection<'_>,
        skip: &BTreeMap<String, i64>,
    ) -> Result<Option<Send>, CoreStoreError> {
        Ok(
            match self.claim_catalog_flow_with(input, skip, FlowTemplates::Unavailable)? {
                Claim::Send(send) => Some(send),
                Claim::Nothing | Claim::ReadTemplates => None,
            },
        )
    }

    /// Reconcile again at claim time so recovery never sends a superseded ensure.
    pub fn claim_catalog_flow_with(
        &self,
        input: &FlowSelection<'_>,
        skip: &BTreeMap<String, i64>,
        templates: FlowTemplates<'_>,
    ) -> Result<Claim, CoreStoreError> {
        if !self.catalog_has_applied_read() {
            return Ok(Claim::Nothing);
        }
        let work = self.with_read(|c| {
            let projection = *self.read_catalog_projection();
            if selection_is_current(c, input, projection)? {
                let ensure_held = Self::flow_instance_ensure_waits_in(c, input.agent)?;
                claim_work(c, input, skip, templates, ensure_held)
            } else {
                Ok(ClaimWork::Nothing)
            }
        })?;
        match work {
            ClaimWork::Nothing => return Ok(Claim::Nothing),
            ClaimWork::ReadTemplates => return Ok(Claim::ReadTemplates),
            ClaimWork::Write => {}
        }
        // The read only filters out claims with no work. Check eligibility and
        // reconcile again on the writer: the read may no longer be current.
        self.with_conn_mut(|c| {
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let c = &tx;
            let agent = input.agent;
            let projection = self.read_catalog_projection();
            if !selection_is_current(c, input, *projection)? {
                return Ok(Claim::Nothing);
            }
            let ensure_held = Self::flow_instance_ensure_waits_in(c, agent)?;
            if ensure_held && claim_work(c, input, skip, templates, ensure_held)? != ClaimWork::Write {
                return Ok(Claim::Nothing);
            }
            let withdrawing = catalog_reconcile::is_withdrawing_swe_head_rollout(c, agent)?;
            let listed = input.listed.filter(|_| !withdrawing);
            let mut waiting = BTreeSet::new();
            if let Some(listed) = listed {
                if rewrite_listed_flows(c, agent, listed)? {
                    bump_revision(c, agent, crate::now_ms())?;
                }
                reconcile(c, agent, listed, false)?;
                if !ensure_held {
                    waiting = template_check::settle(c, agent, listed, skip, templates)?;
                }
            }
            let ensure_allowed = !ensure_held && listed.is_some();
            let next = desired(c, agent)?.into_values()
                .find(|row| can_send(row, ensure_allowed, skip) && !waiting.contains(&row.package));
            let send = if let Some(row) = next {
                let attempt = row.attempt.checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?;
                let require_covered = row.desired == "on" && row.pending.is_none()
                    && catalog_reconcile::was_swe_head_rollout(c, agent)?
                    && !choices(c, agent)?.contains_key(&row.package)
                    && !ability::flows(c, agent)?.contains_key(&row.package);
                let rollout_cleanup = withdrawing && row.desired == "off";
                c.execute("UPDATE agent_catalog_flow_desired SET attempt=?3 WHERE agent_id=?1 AND package=?2",
                          params![agent, row.package, attempt])?;
                Claim::Send(Send { agent_id: agent.to_owned(), package: row.package, generation: row.generation,
                    ensure: row.desired == "on", require_covered, rollout_cleanup, attempt, event_seq: row.event_seq,
                    fallback_persona: input.fallback_persona.to_owned() })
            } else if waiting.is_empty() {
                Claim::Nothing
            } else {
                Claim::ReadTemplates
            };
            tx.commit()?;
            Ok(send)
        })
    }

    pub fn settle_catalog_flow(
        &self,
        send: &Send,
        answer: Answer,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn_mut(|c| {
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let agent = send.agent_id.as_str();
            let package = send.package.as_str();
            if !eligible(&tx, agent)? {
                return Ok(false);
            }
            let mapped = mapped_id(package).ok_or(rusqlite::Error::InvalidQuery)?;
            let (seq, observed, observed_card) = match &answer {
                Answer::State(state, card, seq) => (*seq, Some(*state), card.as_deref()),
                Answer::Removed(seq) => (*seq, seq.map(|_| State::NotInstalled), None),
                Answer::Superseded { .. } | Answer::Refused { .. } => (None, None, None),
            };
            // A newer Basal state may arrive in the reply to a superseded command.
            // Still record it, without settling that command's local intent.
            let stale = match seq {
                Some(seq) => {
                    !observation::record(&tx, agent, &mapped, Some(seq), observed, observed_card)?
                        && observation::has_newer(&tx, agent, &mapped, seq)?
                }
                None => false,
            };
            let Some(row) = desired(&tx, agent)?.remove(package).filter(|row| {
                !row.answered
                    && row.generation == send.generation
                    && row.attempt == send.attempt
                    && row.event_seq == send.event_seq
            }) else {
                tx.commit()?;
                return Ok(false);
            };
            if seq.is_none() && !matches!(&answer, Answer::Superseded { .. }) {
                observation::record(&tx, agent, &mapped, None, observed, observed_card)?;
            }
            if let Some(key) = &row.pending {
                intent::settle(&tx, send, key, &answer, now)?;
            }
            let retry_cleanup = send.rollout_cleanup && matches!(answer, Answer::Superseded { .. });
            let (generation, attempt) = match &answer {
                Answer::Superseded { current } if retry_cleanup => (
                    send.generation
                        .max(*current)
                        .checked_add(1)
                        .ok_or(rusqlite::Error::InvalidQuery)?,
                    0,
                ),
                // Remember Basal's generation as a floor, not as a local send
                // that a later catalog rebuild could replay.
                Answer::Superseded { current } => (send.generation.max(*current), 0),
                _ => (send.generation, send.attempt),
            };
            let (target, state, card, error) = match &answer {
                // Replay answers still settle their own request. They cannot
                // uncheck a choice based on a state Basal has already replaced.
                Answer::State(..) if stale => (
                    "on",
                    row.status.state.as_deref(),
                    row.status.card_id.as_deref(),
                    None,
                ),
                Answer::State(state, card, _) => {
                    let target = if *state == State::NotInstalled {
                        // While an ability brings the package, this ensure
                        // says nothing about the person's own choice.
                        if !ability::flows(&tx, agent)?.contains_key(package) {
                            delete_choice(&tx, agent, package, now)?;
                        }
                        "absent"
                    } else {
                        "on"
                    };
                    (target, Some(state.as_str()), card.as_deref(), None)
                }
                Answer::Removed(_) => ("off", None, None, None),
                Answer::Superseded { .. } => {
                    // An unlisted intent has not installed a choice. Retire it without
                    // dispatching a remove against the newer copy.
                    let target = if row.pending.is_some() {
                        "off"
                    } else {
                        row.desired.as_str()
                    };
                    (
                        target,
                        row.status.state.as_deref(),
                        row.status.card_id.as_deref(),
                        None,
                    )
                }
                // An unlisted refusal has already superseded the ensure with a remove.
                Answer::Refused { code, .. } => {
                    (row.desired.as_str(), None, None, Some(code.as_str()))
                }
            };
            tx.execute(
                "UPDATE agent_catalog_flow_desired SET desired=?4,answered=?10,last_state=?5,
                 last_card_id=?6,last_error_code=?7,generation=?8,attempt=?9
                 WHERE agent_id=?1 AND package=?2 AND generation=?3",
                params![
                    agent,
                    package,
                    send.generation,
                    target,
                    state,
                    card,
                    error,
                    generation,
                    attempt,
                    !retry_cleanup,
                ],
            )?;
            if send.rollout_cleanup {
                catalog_reconcile::finish_swe_head_rollout_withdrawal(&tx, agent)?;
            }
            tx.commit()?;
            Ok(true)
        })
    }
}

fn delete_choice(c: &Connection, agent: &str, package: &str, now: i64) -> rusqlite::Result<()> {
    if c.execute(
        "DELETE FROM agent_configuration_item WHERE agent_id=?1 AND kind='flow' AND item_id=?2",
        params![agent, package],
    )? > 0
    {
        bump_revision(c, agent, now)?;
    }
    Ok(())
}

fn bump_revision(c: &Connection, agent: &str, now: i64) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE agent_configuration SET revision=revision+1,updated_at_ms=?2,updated_by='system' WHERE agent_id=?1",
        params![agent, now],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
