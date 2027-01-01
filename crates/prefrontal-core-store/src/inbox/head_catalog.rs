//! Durable ownership and admission for head catalog holds. The caller computes
//! policy outside the writer and translates the versioned snapshot in one
//! place. The store uses typed columns for admission and identity; SQL never
//! reads the snapshot. Write the snapshot and its typed projection together.
//! An unsupported, unreadable or inconsistent snapshot fails closed as waiting.
//! A policy transition compares scope, hold ID, revision and state. A stale
//! comparison is not an error. Claiming an attempt or posting a continuation
//! commits together with its binding; neither needs a runner or trust read.
//! A hold leaves message expiry alone: it never extends one, and Sleep and a
//! move still pause the same expiries as without a hold.

mod lifecycle;
mod receipt;
#[cfg(test)]
mod tests;

pub(crate) use lifecycle::retire_head;
pub(super) use receipt::{
    proven_refused, record_admission, refused_run, settle_refusal, submission_id, transition_valid,
};
pub use receipt::{HeadCatalogDisposition, HeadCatalogRefusal, HeadCatalogRefusalProof};

use super::{attempt::InboxAttempt, claim, InboxTarget, RUNNER_HEAD_ADAPTER};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{named_params, params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const HEAD_CATALOG_SNAPSHOT_VERSION: i64 = 1;
pub const HEAD_CATALOG_CONTINUATION: &str = "head_catalog_continuation";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HeadCatalogKind {
    PendingInbox,
    StoppedTurn,
}

impl HeadCatalogKind {
    fn token(self) -> &'static str {
        match self {
            Self::PendingInbox => "pending_inbox",
            Self::StoppedTurn => "stopped_turn",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HeadCatalogState {
    Waiting,
    Released,
    Episode,
    Unverified,
}

impl HeadCatalogState {
    fn token(self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Released => "released",
            Self::Episode => "episode",
            Self::Unverified => "unverified",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HeadCatalogScope {
    pub agent_id: String,
    pub residence_epoch: i64,
    pub runner_module: String,
    pub native_session: String,
}

impl HeadCatalogScope {
    fn at(agent_id: &str, residence_epoch: i64, address: &Value) -> Option<Self> {
        Some(Self {
            agent_id: agent_id.into(),
            residence_epoch,
            runner_module: address["runner_module"].as_str()?.into(),
            native_session: address["session"].as_str()?.into(),
        })
    }

    pub fn of_attempt(attempt: &InboxAttempt) -> Option<Self> {
        Self::for_send(
            &attempt.target,
            &attempt.adapter,
            attempt.residence_epoch,
            &attempt.address,
        )
    }

    fn of_send(attempt: &super::HeadSendAttempt) -> Option<Self> {
        Self::for_send(
            &attempt.target,
            &attempt.adapter,
            attempt.residence_epoch,
            &attempt.address,
        )
    }

    fn for_send(target: &InboxTarget, adapter: &str, epoch: i64, address: &Value) -> Option<Self> {
        let InboxTarget::Head(agent) = target else {
            return None;
        };
        (adapter == RUNNER_HEAD_ADAPTER)
            .then(|| Self::at(agent, epoch, address))
            .flatten()
    }

    fn is_current(&self, c: &Connection) -> rusqlite::Result<bool> {
        Ok(
            matches!(claim::residence(c, &InboxTarget::Head(self.agent_id.clone()))?,
            Some((epoch, adapter, address)) if adapter == RUNNER_HEAD_ADAPTER
            && Self::at(&self.agent_id, epoch, &address).as_ref() == Some(self)),
        )
    }
}

/// Projection of the separately owned policy state, with no request or prompt.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct HeadCatalogPolicyRecord {
    pub hold_id: String,
    pub revision: i64,
    pub state: HeadCatalogState,
    pub blocked_send_id: Option<String>,
    pub blocked_run_id: Option<String>,
    pub stopped_run_id: Option<String>,
    pub snapshot_version: i64,
    pub snapshot: Option<String>,
}

impl HeadCatalogPolicyRecord {
    pub fn supported(&self) -> bool {
        #[derive(Deserialize)]
        struct Header<'a> {
            id: &'a str,
            revision: i64,
            state: HeadCatalogState,
        }
        if self.snapshot_version != HEAD_CATALOG_SNAPSHOT_VERSION {
            return false;
        }
        if self.state == HeadCatalogState::Unverified && self.snapshot.is_none() {
            return true;
        }
        // An unverified stop can carry the prior episode in its opaque
        // snapshot while its full status is unreadable.
        self.snapshot.as_ref().is_some_and(|json| {
            serde_json::from_str::<Header<'_>>(json).is_ok_and(|header| {
                header.id == self.hold_id
                    && header.revision == self.revision
                    && header.state == self.state
            })
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HeadCatalogHold {
    pub scope: HeadCatalogScope,
    pub kind: HeadCatalogKind,
    pub policy: HeadCatalogPolicyRecord,
    pub triggering_attempt_id: Option<String>,
    pub triggering_run_id: Option<String>,
    pub claimed_attempt_id: Option<String>,
    pub claimed_send_id: Option<String>,
    pub continuation_item_id: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

impl HeadCatalogHold {
    /// False means keep the row but do not schedule or dispatch it.
    pub fn snapshot_supported(&self) -> bool {
        if self.policy.supported() {
            return true;
        }
        static REPORTED: std::sync::Once = std::sync::Once::new();
        REPORTED.call_once(|| {
            tracing::warn!(hold_id = %self.policy.hold_id, version = self.policy.snapshot_version,
                "head catalog hold has an unsupported or inconsistent policy snapshot");
        });
        false
    }

    /// A binding belongs to the store, not to the policy snapshot. The caller
    /// applies the binding to its in-memory policy before computing a receipt.
    fn bound_to(&self, attempt: &InboxAttempt) -> bool {
        self.bound_to_send(&attempt.attempt_id, &actual_send(attempt))
    }

    fn bound_to_send(&self, id: &str, send: &str) -> bool {
        self.claimed_attempt_id.as_deref() == Some(id)
            && self.claimed_send_id.as_deref() == Some(send)
    }
}

pub enum HeadSendEligibility {
    Blocked,
    Expired,
    Ready(Option<Box<HeadCatalogHold>>),
}

/// What may happen now with a send the runner has no record of. A runner keeps
/// its record of a send as long as the session lives, so a repeat under the same
/// send ID is safe after any wait, but only in the same session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HeadRepeat {
    /// Sleep or a move keeps the message here.
    Asleep,
    /// A catalog hold of this head keeps the message here.
    Held,
    /// The head lives in another session, which this send can no longer reach.
    SessionLeft,
    /// Nothing holds the message. `age_ms` is how long the send has gone without
    /// a record, not counting the time it was held.
    Free { age_ms: i64 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HeadCatalogChange {
    Applied,
    Stale,
    Ineligible,
}

fn decode(row: &Row<'_>, kind: HeadCatalogKind) -> rusqlite::Result<HeadCatalogHold> {
    let state: String = row.get("state")?;
    let state = super::decode(serde_json::Value::String(state).to_string())?;
    Ok(HeadCatalogHold {
        scope: HeadCatalogScope {
            agent_id: row.get("agent_id")?,
            residence_epoch: row.get("residence_epoch")?,
            runner_module: row.get("runner_module")?,
            native_session: row.get("native_session")?,
        },
        kind,
        policy: HeadCatalogPolicyRecord {
            hold_id: row.get("hold_id")?,
            revision: row.get("revision")?,
            state,
            blocked_send_id: row.get("blocked_send_id")?,
            blocked_run_id: row.get("blocked_run_id")?,
            stopped_run_id: row.get("stopped_run_id")?,
            snapshot_version: row.get("snapshot_version")?,
            snapshot: row.get("policy_snapshot_json")?,
        },
        triggering_attempt_id: row.get("triggering_attempt_id")?,
        triggering_run_id: row.get("triggering_run_id")?,
        claimed_attempt_id: row.get("claimed_attempt_id")?,
        claimed_send_id: row.get("claimed_send_id")?,
        continuation_item_id: row.get("continuation_item_id")?,
        created_at_ms: row.get("created_at_ms")?,
        updated_at_ms: row.get("updated_at_ms")?,
    })
}

fn load(
    c: &Connection,
    agent: &str,
    kind: HeadCatalogKind,
) -> rusqlite::Result<Option<HeadCatalogHold>> {
    c.query_row(
        "SELECT * FROM head_catalog_hold WHERE agent_id=?1 AND kind=?2",
        params![agent, kind.token()],
        |row| decode(row, kind),
    )
    .optional()
}

fn scoped(
    c: &Connection,
    scope: &HeadCatalogScope,
    kind: HeadCatalogKind,
) -> rusqlite::Result<Option<HeadCatalogHold>> {
    Ok(load(c, &scope.agent_id, kind)?.filter(|hold| &hold.scope == scope))
}

fn insert(c: &Connection, hold: &HeadCatalogHold) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO head_catalog_hold(agent_id,kind,residence_epoch,runner_module,native_session,
            hold_id,revision,state,triggering_attempt_id,triggering_run_id,blocked_send_id,
            blocked_run_id,stopped_run_id,claimed_attempt_id,claimed_send_id,continuation_item_id,
            snapshot_version,policy_snapshot_json,created_at_ms,updated_at_ms)
         VALUES(:agent,:kind,:epoch,:runner,:session,:hold,:revision,:state,:attempt,:run,:blocked_send,
            :blocked_run,:stopped_run,:claimed_attempt,:claimed_send,:item,:version,:snapshot,:created,:updated)",
        named_params! {
            ":agent": hold.scope.agent_id, ":kind": hold.kind.token(),
            ":epoch": hold.scope.residence_epoch, ":runner": hold.scope.runner_module,
            ":session": hold.scope.native_session, ":hold": hold.policy.hold_id,
            ":revision": hold.policy.revision, ":state": hold.policy.state.token(),
            ":attempt": hold.triggering_attempt_id, ":run": hold.triggering_run_id,
            ":blocked_send": hold.policy.blocked_send_id, ":blocked_run": hold.policy.blocked_run_id,
            ":stopped_run": hold.policy.stopped_run_id, ":claimed_attempt": hold.claimed_attempt_id,
            ":claimed_send": hold.claimed_send_id, ":item": hold.continuation_item_id,
            ":version": hold.policy.snapshot_version, ":snapshot": hold.policy.snapshot,
            ":created": hold.created_at_ms, ":updated": hold.updated_at_ms,
        },
    )?;
    Ok(())
}

fn delete(c: &Connection, hold: &HeadCatalogHold) -> rusqlite::Result<bool> {
    Ok(c.execute(
        "DELETE FROM head_catalog_hold WHERE hold_id=?1 AND revision=?2 AND state=?3",
        params![
            hold.policy.hold_id,
            hold.policy.revision,
            hold.policy.state.token()
        ],
    )? == 1)
}

fn actual_send(attempt: &InboxAttempt) -> String {
    if attempt
        .wire_request
        .as_ref()
        .is_some_and(|request| request["_core_media"]["fallback_reason"].is_string())
    {
        format!("{}-text", attempt.send_id)
    } else {
        attempt.send_id.clone()
    }
}

impl AlfonsoCoreStore {
    pub fn inbox_head_catalog_hold(
        &self,
        scope: &HeadCatalogScope,
        kind: HeadCatalogKind,
    ) -> Result<Option<HeadCatalogHold>, CoreStoreError> {
        self.with_inbox_reader("head_catalog_hold", |c| {
            if !scope.is_current(c)? {
                return Ok(None);
            }
            scoped(c, scope, kind)
        })
    }

    /// Revalidate a released send or a repeat using the original send ID.
    pub fn inbox_head_catalog_can_dispatch(
        &self,
        attempt_id: &str,
        enabled: bool,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_reader("head_catalog_dispatch", |c| {
            let Some(attempt) = super::attempt::get_head_send_attempt(c, attempt_id)? else {
                return Ok(false);
            };
            let Some(scope) = HeadCatalogScope::of_send(&attempt) else {
                return Ok(true);
            };
            CatalogDispatch::of_send(&attempt, &scope, enabled, now).allowed(
                c,
                &current_holds(c, &scope)?,
                &self.head_availability,
            )
        })
    }

    pub fn inbox_head_send_eligibility(
        &self,
        id: &str,
        send: &str,
        now: i64,
    ) -> Result<HeadSendEligibility, CoreStoreError> {
        self.with_inbox_reader("head_send_eligibility", |c| {
            let Some(attempt) = super::attempt::get_head_send_attempt(c, id)? else {
                return Ok(HeadSendEligibility::Blocked);
            };
            send_eligibility(c, &attempt, send, now, &self.head_availability)
        })
    }

    /// Whether a send the runner has no record of may be repeated. While this
    /// answers `Held`, stamp the attempt with `inbox_report_progress`: a catalog
    /// hold leaves no record of its duration, so the age counts from that stamp.
    pub fn inbox_head_catalog_repeat(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> Result<Option<HeadRepeat>, CoreStoreError> {
        self.with_inbox_reader("head_catalog_repeat", |c| {
            let Some(attempt) = super::attempt::get_attempt(c, attempt_id)? else {
                return Ok(None);
            };
            let Some(scope) = HeadCatalogScope::of_attempt(&attempt) else {
                return Ok(None);
            };
            let asleep = claim::dnd_hold(c, &attempt.target)?;
            if claim::move_hold_active(c, &attempt.target)?
                || asleep.is_active() && !members_pass_hold(c, &attempt.attempt_id, asleep)?
            {
                return Ok(Some(HeadRepeat::Asleep));
            }
            if !scope.is_current(c)? && claim::residence(c, &attempt.target)?.is_some() {
                return Ok(Some(HeadRepeat::SessionLeft));
            }
            for hold in current_holds(c, &scope)?.into_iter().flatten() {
                // A message that may pass Sleep does not wait for a stopped turn,
                // because its continuation sleeps with the head.
                if hold.kind == HeadCatalogKind::StoppedTurn && asleep.is_active() {
                    continue;
                }
                if !hold.snapshot_supported()
                    || hold.policy.state == HeadCatalogState::Waiting
                    || hold.policy.state == HeadCatalogState::Released && !hold.bound_to(&attempt)
                {
                    return Ok(Some(HeadRepeat::Held));
                }
            }
            let since: i64 = c.query_row(
                "SELECT max(coalesce(sending_at_ms,created_at_ms),coalesce(last_report_ms,0))
                 FROM inbox_attempt WHERE attempt_id=?1",
                [attempt_id],
                |r| r.get(0),
            )?;
            let age_ms = super::dnd::effective_age_after_expiry(c, &scope.agent_id, since, now)?;
            Ok(Some(HeadRepeat::Free { age_ms }))
        })
    }

    /// Fetch the hold for the send that actually went out, not an earlier
    /// photo send that shares the attempt with a text fallback.
    pub fn inbox_head_catalog_bound_hold(
        &self,
        attempt_id: &str,
        send_id: &str,
    ) -> Result<Option<HeadCatalogHold>, CoreStoreError> {
        self.with_inbox_reader("head_catalog_bound", |c| {
            let Some(attempt) = super::attempt::get_head_send_attempt(c, attempt_id)? else {
                return Ok(None);
            };
            let Some(scope) = HeadCatalogScope::of_send(&attempt) else {
                return Ok(None);
            };
            if attempt.actual_send_id != send_id || !scope.is_current(c)? {
                return Ok(None);
            }
            receipt::bound_hold_for_send(c, &scope, attempt_id, send_id)
        })
    }
}

pub(super) fn retire_released_session(
    tx: &rusqlite::Transaction<'_>,
    attempt: &InboxAttempt,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some(scope) = HeadCatalogScope::of_attempt(attempt) {
        for kind in [HeadCatalogKind::StoppedTurn, HeadCatalogKind::PendingInbox] {
            if let Some(hold) = scoped(tx, &scope, kind)? {
                lifecycle::retire(tx, &hold, now)?;
            }
        }
    }
    Ok(())
}

pub(super) enum Admission {
    Ordinary,
    Blocked,
    HeldInput(HeadCatalogHold),
    Continuation(HeadCatalogHold),
}

impl Admission {
    pub(super) fn permits(&self, item: &super::InboxItem) -> bool {
        match self {
            Self::Blocked => false,
            Self::Continuation(hold) => hold.continuation_item_id.as_deref() == Some(&item.item_id),
            _ => item.family != HEAD_CATALOG_CONTINUATION || item.principal != "core",
        }
    }

    pub(super) fn bind(
        &self,
        tx: &rusqlite::Transaction<'_>,
        attempt: &str,
        send: &str,
        now: i64,
    ) -> rusqlite::Result<bool> {
        let hold = match self {
            Self::HeldInput(hold) | Self::Continuation(hold) => hold,
            Self::Ordinary => return Ok(true),
            Self::Blocked => return Ok(false),
        };
        let changed = tx.execute(
            "UPDATE head_catalog_hold SET claimed_attempt_id=?3,claimed_send_id=?4,updated_at_ms=?5
             WHERE hold_id=?1 AND revision=?2 AND state='released' AND claimed_attempt_id IS NULL",
            params![
                hold.policy.hold_id,
                hold.policy.revision,
                attempt,
                send,
                now
            ],
        )?;
        if changed != 1 {
            return Ok(false);
        }
        tx.execute(
            "UPDATE inbox_attempt SET catalog_hold_id=?2 WHERE attempt_id=?1",
            params![attempt, hold.policy.hold_id],
        )?;
        Ok(true)
    }
}

pub(super) fn admission(
    c: &Connection,
    target: &InboxTarget,
    adapter: &str,
    epoch: i64,
    address: &Value,
    enabled: bool,
) -> rusqlite::Result<Admission> {
    let InboxTarget::Head(agent) = target else {
        return Ok(Admission::Ordinary);
    };
    if adapter != RUNNER_HEAD_ADAPTER {
        return Ok(Admission::Ordinary);
    }
    let Some(scope) = HeadCatalogScope::at(agent, epoch, address) else {
        return Ok(Admission::Ordinary);
    };
    let holds = current_holds(c, &scope)?;
    if holds
        .iter()
        .flatten()
        .any(|hold| !hold.snapshot_supported())
    {
        return Ok(Admission::Blocked);
    }
    for hold in holds.into_iter().flatten() {
        if hold.kind == HeadCatalogKind::StoppedTurn && claim::dnd_hold(c, target)?.is_active() {
            // The claim still excludes items that do not pass do-not-disturb.
            // The continuation cannot dispatch until the head wakes.
            continue;
        }
        if hold.policy.state == HeadCatalogState::Waiting {
            return Ok(Admission::Blocked);
        }
        if hold.policy.state == HeadCatalogState::Released {
            return Ok(if !enabled || hold.claimed_attempt_id.is_some() {
                Admission::Blocked
            } else if hold.kind == HeadCatalogKind::PendingInbox {
                Admission::HeldInput(hold)
            } else {
                Admission::Continuation(hold)
            });
        }
    }
    Ok(Admission::Ordinary)
}

fn current_holds(
    c: &Connection,
    scope: &HeadCatalogScope,
) -> rusqlite::Result<[Option<HeadCatalogHold>; 2]> {
    Ok([
        scoped(c, scope, HeadCatalogKind::StoppedTurn)?,
        scoped(c, scope, HeadCatalogKind::PendingInbox)?,
    ])
}

fn members_pass_hold(c: &Connection, id: &str, dnd: super::DndHold) -> rusqlite::Result<bool> {
    let mut statement = c.prepare_cached(
        "SELECT i.family,i.source_json,i.dnd_exempt,
        coalesce(i.attempt_id=?1 AND i.state='in_flight',0)
        FROM inbox_attempt_member m JOIN inbox_item i USING(item_id)
        WHERE m.attempt_id=?1 AND m.kept=1",
    )?;
    let mut rows = statement.query([id])?;
    let mut present = false;
    while let Some(row) = rows.next()? {
        present = true;
        if !row.get::<_, bool>(3)?
            || !super::item::passes_dnd(
                dnd,
                &row.get::<_, String>(0)?,
                &super::decode(row.get(1)?)?,
                row.get(2)?,
            )
        {
            return Ok(false);
        }
    }
    Ok(present)
}

pub(super) fn can_dispatch(
    c: &Connection,
    attempt: &InboxAttempt,
    enabled: bool,
    now: i64,
    availability: &crate::head_availability::Availability,
) -> rusqlite::Result<bool> {
    let Some(scope) = HeadCatalogScope::of_attempt(attempt) else {
        return Ok(true);
    };
    let related: Option<String> = c.query_row(
        "SELECT catalog_hold_id FROM inbox_attempt WHERE attempt_id=?1",
        [&attempt.attempt_id],
        |r| r.get(0),
    )?;
    CatalogDispatch {
        scope: &scope,
        target: &attempt.target,
        id: &attempt.attempt_id,
        send: &actual_send(attempt),
        related: related.is_some(),
        enabled,
        now,
    }
    .allowed(c, &current_holds(c, &scope)?, availability)
}

struct CatalogDispatch<'a> {
    scope: &'a HeadCatalogScope,
    target: &'a InboxTarget,
    id: &'a str,
    send: &'a str,
    related: bool,
    enabled: bool,
    now: i64,
}

impl<'a> CatalogDispatch<'a> {
    fn of_send(
        attempt: &'a super::HeadSendAttempt,
        scope: &'a HeadCatalogScope,
        enabled: bool,
        now: i64,
    ) -> Self {
        Self {
            scope,
            target: &attempt.target,
            id: &attempt.attempt_id,
            send: &attempt.actual_send_id,
            related: attempt.catalog_hold_id.is_some(),
            enabled,
            now,
        }
    }

    fn allowed(
        &self,
        c: &Connection,
        holds: &[Option<HeadCatalogHold>; 2],
        availability: &crate::head_availability::Availability,
    ) -> rusqlite::Result<bool> {
        if holds.iter().all(Option::is_none) {
            return Ok(!self.related);
        }
        if holds
            .iter()
            .flatten()
            .any(|hold| !hold.snapshot_supported())
        {
            return Ok(false);
        }
        let asleep = claim::dnd_hold_at(c, self.target, self.now)?;
        let mut matched = None;
        for hold in holds.iter().flatten() {
            if hold.kind == HeadCatalogKind::StoppedTurn && asleep.is_active() {
                continue;
            }
            match hold.policy.state {
                HeadCatalogState::Waiting => return Ok(false),
                HeadCatalogState::Released if hold.bound_to_send(self.id, self.send) => {
                    matched = Some(hold.kind);
                    break;
                }
                HeadCatalogState::Released => return Ok(false),
                _ => {}
            }
        }
        if asleep.is_active() && !members_pass_hold(c, self.id, asleep)? {
            return Ok(false);
        }
        if let Some(kind) = matched {
            if !self.enabled || !lifecycle::release_eligible(c, self.scope, kind, self.now)? {
                return Ok(false);
            }
            return members_sendable(c, self.id, self.now, Some(availability));
        }
        Ok(!self.related)
    }
}

fn send_eligibility(
    c: &Connection,
    attempt: &super::HeadSendAttempt,
    send: &str,
    now: i64,
    availability: &crate::head_availability::Availability,
) -> rusqlite::Result<HeadSendEligibility> {
    use HeadSendEligibility::*;
    let Some(scope) = HeadCatalogScope::of_send(attempt) else {
        return Ok(Blocked);
    };
    if attempt.phase != super::AttemptPhase::Sending
        || attempt.body_cleared
        || attempt.actual_send_id != send
        || !scope.is_current(c)?
    {
        return Ok(Blocked);
    }
    if attempt.expires_at_ms.is_some_and(|expires| expires <= now) {
        return Ok(Expired);
    }
    let holds = current_holds(c, &scope)?;
    if claim::move_hold_active(c, &attempt.target)?
        || claim::target_terminal(c, &attempt.target)?
        || !CatalogDispatch::of_send(attempt, &scope, true, now).allowed(c, &holds, availability)?
        || !members_sendable(c, &attempt.attempt_id, now, Some(availability))?
    {
        return Ok(Blocked);
    }
    Ok(Ready(
        holds
            .into_iter()
            .flatten()
            .find(|hold| hold.bound_to_send(&attempt.attempt_id, send))
            .map(Box::new),
    ))
}

const SENDABLE_MEMBERS: &str = "SELECT coalesce(i.attempt_id=?1 AND i.state='in_flight',0),
            i.expires_at_ms IS NOT NULL AND i.expires_at_ms<=?2, i.family, i.item_id
            FROM inbox_attempt_member m JOIN inbox_item i USING(item_id)
            WHERE m.attempt_id=?1 AND m.kept=1";

/// Whether the attempt still owns every item it would send, and none has expired.
pub(super) fn members_sendable(
    c: &Connection,
    attempt_id: &str,
    now: i64,
    availability: Option<&crate::head_availability::Availability>,
) -> rusqlite::Result<bool> {
    let mut statement = c.prepare_cached(SENDABLE_MEMBERS)?;
    let mut rows = statement.query(params![attempt_id, now])?;
    let mut present = false;
    while let Some(row) = rows.next()? {
        present = true;
        if !row.get::<_, bool>(0)? {
            return Ok(false);
        }
        if row.get::<_, bool>(1)? {
            if availability.is_none() || row.get::<_, String>(2)? != super::adopt_c::PEER_MESSAGE {
                return Ok(false);
            }
            let Some(item) = super::load_item(c, &row.get::<_, String>(3)?)? else {
                return Ok(false);
            };
            if super::dnd::expiry_passed(c, &item, now, availability)? {
                return Ok(false);
            }
        }
    }
    Ok(present)
}

/// Whether an item this hold covers is still waiting or in delivery. A hold
/// whose last item expired, was withdrawn or was retired no longer applies.
pub(super) fn holds_items(
    c: &Connection,
    hold_id: &str,
    target: &InboxTarget,
) -> rusqlite::Result<bool> {
    let (kind, id) = super::target_parts(target);
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_attempt a JOIN inbox_attempt_member m USING(attempt_id)
            JOIN inbox_item i USING(item_id) WHERE a.catalog_hold_id=?1 AND m.kept=1
              AND i.target_kind=?2 AND i.target_id=?3 AND i.state IN ('pending','in_flight','unconfirmed'))",
        params![hold_id, kind, id],
        |r| r.get(0),
    )
}

/// Free a released hold from an attempt that delivered nothing.
pub(super) fn abandon(c: &Connection, attempt: &str, now: i64) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE head_catalog_hold SET claimed_attempt_id=NULL,claimed_send_id=NULL,updated_at_ms=?2
            WHERE claimed_attempt_id=?1 AND state='released'",
        params![attempt, now],
    )?;
    Ok(())
}

pub(super) fn save_actual_send(
    c: &Connection,
    attempt: &InboxAttempt,
    request: &Value,
) -> rusqlite::Result<()> {
    if request["_core_media"]["fallback_reason"].is_string() {
        c.execute(
            "UPDATE head_catalog_hold SET claimed_send_id=?3 WHERE claimed_attempt_id=?1
                AND state='released' AND claimed_send_id=?2",
            params![
                attempt.attempt_id,
                attempt.send_id,
                format!("{}-text", attempt.send_id)
            ],
        )?;
    }
    Ok(())
}

fn prune_pending(c: &Connection, agent: &str) -> rusqlite::Result<()> {
    let Some(hold) = load(c, agent, HeadCatalogKind::PendingInbox)? else {
        return Ok(());
    };
    if hold.claimed_attempt_id.is_none()
        && !holds_items(
            c,
            &hold.policy.hold_id,
            &InboxTarget::Head(agent.to_owned()),
        )?
    {
        delete(c, &hold)?;
    }
    Ok(())
}
