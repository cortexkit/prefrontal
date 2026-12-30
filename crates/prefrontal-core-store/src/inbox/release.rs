//! Release records: what a head's do-not-disturb episode held back, and the
//! one release turn that delivers it after the episode ends.
//!
//! The commit that ends an episode (a clear, or the expiry write that leaves
//! the head with no active layer) creates at most one record per (head,
//! episode), with its members, in the same transaction. Members are the items
//! that were pending, non-exempt, unexpired and due at the episode end time and
//! had been inserted by then. Without a wake member, no record is created:
//! quiet items remain available to ordinary delivery with their own attention.
//!
//! While a record is `open` or `claimed` its members are reserved: no other
//! claim takes them. One claim with trigger `release` takes the members once
//! every layer is inactive, the record carries no claim block and the head is
//! idle, or hosted by a runner whose queue is safe during a turn. The record
//! is the delivery's anchor for a cohort containing a wake member.
//! Members' own claim blocks, due-ness, policy readiness
//! and the DND gate do not apply to that claim.
//!
//! The record follows its attempt in the transaction that changes the attempt:
//! [`on_abandoned`] runs inside every abandonment, [`on_receipt`] inside every
//! receipt and [`on_undeliverable`] inside the head mapping's retirement of a
//! rejected delivery, so record and attempt never disagree between two reads. A
//! layer set cancels the record in the set's own transaction (see `dnd.rs`).
//!
//! Stored record states: `pending` is an open record, `in_flight` a claimed
//! one; `closed` and `cancelled` are final.

use cortexkit_role_agent_inbox::{post::Attention, read::ItemState};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    attempt, claim, decode, encode, fold, load_item, ActivityObservation, AttemptPhase,
    ClaimTrigger, ClaimedInbox, InboxItem, InboxTarget, ReceiptOutcome, ReturnCause,
    RUNNER_HEAD_ADAPTER, RUNNER_HEAD_QUEUE,
};
use crate::{mint_id, AlfonsoCoreStore, CoreStoreError};

/// The release-record states of the release-record table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReleaseState {
    /// Waiting for its release claim; members are reserved.
    Open,
    /// Held by its current release attempt; members are reserved.
    Claimed,
    /// Delivered, or found with nothing left to deliver.
    Closed,
    /// Cancelled by a layer set before its attempt reached `sending`.
    Cancelled,
}

impl ReleaseState {
    fn stored(self) -> &'static str {
        match self {
            Self::Open => "pending",
            Self::Claimed => "in_flight",
            Self::Closed => "closed",
            Self::Cancelled => "cancelled",
        }
    }

    fn from_stored(value: &str) -> rusqlite::Result<Self> {
        match value {
            "pending" => Ok(Self::Open),
            "in_flight" => Ok(Self::Claimed),
            "closed" => Ok(Self::Closed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                format!("unknown release state {other}").into(),
            )),
        }
    }
}

/// A claim block an unsent release attempt left on its record. It gates the
/// next release claim and clears under the same conditions as an item's
/// block: a later idle reading for `busy`, a changed epoch or capability set
/// for `capability`, an advanced epoch for `target_session_missing`, and the
/// passing of `retry_at_ms` for `backoff`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReleaseBlock {
    pub kind: String,
    pub boot_id: Option<String>,
    pub activity_seq: Option<i64>,
    pub residence_epoch: Option<i64>,
    pub capabilities: Option<Value>,
    pub retry_at_ms: Option<i64>,
    pub refusal_count: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboxRelease {
    pub release_id: String,
    pub agent_id: String,
    pub episode_id: i64,
    pub episode_start_ms: i64,
    pub episode_end_ms: i64,
    /// True only when no user or agent DND layer participated in the episode.
    #[serde(default)]
    pub move_hold_only: bool,
    pub state: ReleaseState,
    /// The record's current attempt while it is claimed; the last attempt
    /// once it closed through one.
    pub attempt_id: Option<String>,
    pub block: Option<ReleaseBlock>,
    /// Member item ids, in insert order.
    pub members: Vec<String>,
    pub created_at_ms: i64,
    pub closed_at_ms: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct ReleaseClaim {
    pub release_id: String,
    pub expected_residence_epoch: i64,
    /// The module's current reading of the head. The release starts a turn,
    /// so it is claimed only when this reads idle.
    pub observation: ActivityObservation,
    pub now_ms: i64,
}

impl ReleaseClaim {
    pub fn passes_block(&self, record: &InboxRelease) -> bool {
        record.block.as_ref().is_none_or(|block| {
            block_cleared(
                block,
                self.expected_residence_epoch,
                &self.observation,
                self.now_ms,
            )
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ReleaseClaimReply {
    /// The record is claimed; every remaining member is `in_flight` under the
    /// returned attempt.
    Claimed(ClaimedInbox),
    /// No member was still pending, or the episode held no wake member:
    /// the record closed and no turn starts.
    Closed,
    /// The record is not open (claimed, closed, cancelled or unknown).
    NotOpen,
    /// A layer is active for the head.
    DndActive,
    /// The record's own claim block has not cleared.
    Blocked,
    /// The head is not idle.
    Busy,
    /// Ordinary runner work is claimable, but more may still arrive to share its
    /// delivery; the value is when that wait ends and the release can go.
    CoalescingUntil(i64),
    EpochMismatch,
    /// The head is not live, or its residence has no release delivery mode.
    Unavailable,
}

fn row_to_release(c: &Connection, r: &rusqlite::Row<'_>) -> rusqlite::Result<InboxRelease> {
    let release_id: String = r.get("release_id")?;
    let block = match r.get::<_, Option<String>>("block_kind")? {
        Some(kind) => Some(ReleaseBlock {
            kind,
            boot_id: r.get("block_boot_id")?,
            activity_seq: r.get("block_activity_seq")?,
            residence_epoch: r.get("block_residence_epoch")?,
            capabilities: r
                .get::<_, Option<String>>("block_capabilities_json")?
                .map(decode)
                .transpose()?,
            retry_at_ms: r.get("retry_at_ms")?,
            refusal_count: r.get("refusal_count")?,
        }),
        None => None,
    };
    let episode_id = r.get::<_, i64>("episode_id")?;
    let (episode_start_ms, move_hold_only) = c.query_row(
        "SELECT started_at_ms, move_hold_only FROM inbox_dnd_interval WHERE episode_id=?1",
        [episode_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(InboxRelease {
        members: members(c, &release_id)?,
        release_id,
        agent_id: r.get("agent_id")?,
        episode_id,
        episode_start_ms,
        episode_end_ms: r.get("episode_end_ms")?,
        move_hold_only,
        state: ReleaseState::from_stored(&r.get::<_, String>("state")?)?,
        attempt_id: r.get("attempt_id")?,
        block,
        created_at_ms: r.get("created_at_ms")?,
        closed_at_ms: r.get("closed_at_ms")?,
    })
}

fn members(c: &Connection, release_id: &str) -> rusqlite::Result<Vec<String>> {
    c.prepare(
        "SELECT m.item_id FROM inbox_release_member m JOIN inbox_item i USING(item_id)
         WHERE m.release_id=?1 ORDER BY i.insert_seq",
    )?
    .query_map([release_id], |r| r.get(0))?
    .collect()
}

fn load_release(c: &Connection, release_id: &str) -> rusqlite::Result<Option<InboxRelease>> {
    c.query_row(
        "SELECT * FROM inbox_release WHERE release_id=?1",
        [release_id],
        |r| row_to_release(c, r),
    )
    .optional()
}

fn releases_where(c: &Connection, filter: &str, arg: &str) -> rusqlite::Result<Vec<InboxRelease>> {
    let sql = format!(
        "SELECT * FROM inbox_release WHERE {filter} ORDER BY created_at_ms,episode_id,release_id"
    );
    let mut statement = c.prepare(&sql)?;
    let rows = statement.query_map([arg], |r| row_to_release(c, r))?;
    rows.collect()
}

/// The release record an attempt was made for, if it is a release attempt.
fn release_of(c: &Connection, attempt_id: &str) -> rusqlite::Result<Option<String>> {
    Ok(c.query_row(
        "SELECT release_id FROM inbox_attempt WHERE attempt_id=?1 AND trigger='release'",
        [attempt_id],
        |r| r.get::<_, Option<String>>(0),
    )
    .optional()?
    .flatten())
}

fn set_state(
    tx: &Transaction<'_>,
    release_id: &str,
    state: ReleaseState,
    now: i64,
) -> rusqlite::Result<()> {
    let closed_at = matches!(state, ReleaseState::Closed | ReleaseState::Cancelled).then_some(now);
    tx.execute(
        "UPDATE inbox_release SET state=?2,closed_at_ms=?3 WHERE release_id=?1",
        params![release_id, state.stored(), closed_at],
    )?;
    Ok(())
}

/// A receipt the record table answers with "no-op, alarm".
fn alarm(
    tx: &Transaction<'_>,
    attempt_id: &str,
    release_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tracing::error!(attempt_id, release_id, "stale receipt for a release record");
    tx.execute(
        "INSERT INTO inbox_alarm(attempt_id,kind,created_at_ms) VALUES(?1,'stale_release_receipt',?2)",
        params![attempt_id, now],
    )?;
    Ok(())
}

/// Called by `claim::expire_dnd` inside the episode-end commit, for a head
/// whose last active layer just ended at `end`. Creates the episode's record
/// and its members, or nothing when no wake item qualifies. An item already
/// reserved by another open or claimed record is not taken twice.
pub(super) fn create_record(
    tx: &Transaction<'_>,
    head: &str,
    episode_id: i64,
    end: i64,
    now: i64,
    release_hold: super::DndHold,
) -> rusqlite::Result<Option<String>> {
    let continuation = super::account_continuation::AccountContinuations::load(tx, head)?;
    continuation.withdraw_proven(tx, now)?;
    let switched = if let Some(id) = continuation.pending_claimable() {
        super::account_gate::enabled_on_writer(tx)?
            && super::account_gate::early_due(id, super::account_gate::load(tx, head)?.as_ref())
    } else {
        false
    };
    // Items that pass DND must stay available to ordinary delivery, even if
    // still pending when the episode ends. The shared passes_dnd predicate
    // keeps release reservations consistent with ordinary delivery.
    let mut items = tx
        .prepare(
            "SELECT item_id,family,source_json,dnd_exempt,attention FROM inbox_item WHERE target_kind='head' AND target_id=?1 AND state='pending'
               AND created_at_ms<=?2 AND (deliver_after_ms<=?2 OR item_id=?3)
               AND (expires_at_ms IS NULL OR expires_at_ms>?2)
               AND NOT (principal='core' AND family=?4)
               AND NOT EXISTS(SELECT 1 FROM inbox_release_member m JOIN inbox_release r USING(release_id)
                   WHERE m.item_id=inbox_item.item_id AND r.state IN ('pending','in_flight'))
             ORDER BY insert_seq",
        )?
        .query_map(params![head, end, continuation.pending_claimable().filter(|_| switched),
            super::head_catalog::HEAD_CATALOG_CONTINUATION], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                decode::<Value>(r.get(2)?)?,
                r.get::<_, bool>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter(|(id, family, _, _, _)| {
            family != super::account_continuation::FAMILY
                || continuation.pending_claimable() == Some(id.as_str())
        })
        .filter(|(_, family, source, exempt, _)| {
            !super::item::passes_dnd(release_hold, family, source, *exempt)
        })
        .map(|(id, family, _, _, attention)| (id, family, attention))
        .collect::<Vec<_>>();
    // On waking from a restore, leave the rest of the backlog for the next send.
    if let Some(first) = items
        .iter()
        .position(|(_, family, _)| family == crate::restored::INBOX_FAMILY)
    {
        items = vec![items.swap_remove(first)];
    }
    // A hold delays delivery; it must not promote ride or silent attention.
    // Skipping the record also leaves these items unreserved for ordinary claims.
    if !items.iter().any(|(_, _, attention)| attention == "wake") {
        return Ok(None);
    }
    let release_id = mint_id(tx, "inbox-release")?;
    tx.execute(
        "INSERT INTO inbox_release(release_id,agent_id,episode_id,episode_end_ms,state,created_at_ms)
         VALUES(?1,?2,?3,?4,'pending',?5)",
        params![release_id, head, episode_id, end, now],
    )?;
    for (item, _, _) in items {
        tx.execute(
            "INSERT INTO inbox_release_member(release_id,item_id) VALUES(?1,?2)",
            params![release_id, item],
        )?;
    }
    Ok(Some(release_id))
}

/// Called by the store's abandonment, inside its transaction, after the
/// attempt moved to `abandoned` and its members took unsent return. A record
/// still claimed by this attempt goes back to `open`; its members stay
/// reserved by it. Abandonment carries no cause, so no block is recorded.
pub(super) fn on_abandoned(
    tx: &Transaction<'_>,
    attempt_id: &str,
    _now: i64,
) -> rusqlite::Result<()> {
    let Some(release_id) = release_of(tx, attempt_id)? else {
        return Ok(());
    };
    tx.execute(
        "UPDATE inbox_release SET state='pending',attempt_id=NULL
         WHERE release_id=?1 AND state='in_flight' AND attempt_id=?2",
        params![release_id, attempt_id],
    )?;
    Ok(())
}

/// Called by the head adapter's mapping, inside its transaction, after a
/// clean host rejection retired the attempt's in-flight members as
/// `undeliverable`. Nothing is left for the record to deliver, so a record
/// still claimed by this attempt closes; without this it would stay claimed
/// by a settled attempt forever.
pub(super) fn on_undeliverable(
    tx: &Transaction<'_>,
    attempt_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(release_id) = release_of(tx, attempt_id)? else {
        return Ok(());
    };
    let closed = tx.execute(
        "UPDATE inbox_release SET state='closed',closed_at_ms=?3
         WHERE release_id=?1 AND state='in_flight' AND attempt_id=?2",
        params![release_id, attempt_id, now],
    )?;
    if closed != 0 {
        tracing::error!(
            attempt_id,
            release_id,
            "release closed: the host rejected its delivery and its members are undeliverable"
        );
    }
    Ok(())
}

/// Record the claim block an unsent release attempt's cause leaves. A
/// backoff doubles from 5 s per consecutive refusal, capped at 5 min, as an
/// item's does.
fn record_block(
    tx: &Transaction<'_>,
    release_id: &str,
    cause: &ReturnCause,
    now: i64,
) -> rusqlite::Result<()> {
    let clear =
        "UPDATE inbox_release SET block_kind=NULL,block_boot_id=NULL,block_activity_seq=NULL,
        block_residence_epoch=NULL,block_capabilities_json=NULL,retry_at_ms=NULL";
    match cause {
        ReturnCause::Unblocked | ReturnCause::SpendingPlacementChanged => {
            tx.execute(
                &format!("{clear},refusal_count=0 WHERE release_id=?1"),
                [release_id],
            )?;
        }
        ReturnCause::Busy {
            boot_id,
            activity_seq,
        } => {
            tx.execute(
                &format!("{clear},block_kind='busy',block_boot_id=?2,block_activity_seq=?3 WHERE release_id=?1"),
                params![release_id, boot_id, activity_seq],
            )?;
        }
        ReturnCause::Capability {
            residence_epoch,
            capabilities,
        } => {
            tx.execute(
                &format!("{clear},block_kind='capability',block_residence_epoch=?2,block_capabilities_json=?3 WHERE release_id=?1"),
                params![release_id, residence_epoch, encode(capabilities)?],
            )?;
        }
        ReturnCause::SessionMissing { residence_epoch } => {
            tx.execute(
                &format!("{clear},block_kind='target_session_missing',block_residence_epoch=?2 WHERE release_id=?1"),
                params![release_id, residence_epoch],
            )?;
        }
        ReturnCause::Backoff | ReturnCause::RetryAt { .. } => {
            let count: i64 = tx.query_row(
                "SELECT CASE WHEN block_kind='backoff' THEN refusal_count ELSE 0 END FROM inbox_release WHERE release_id=?1",
                [release_id],
                |r| r.get(0),
            )?;
            let count = count + 1;
            let retry = attempt::backoff_retry_at(
                now,
                count,
                match cause {
                    ReturnCause::RetryAt { retry_at_ms } => {
                        Some((*retry_at_ms).min(now.saturating_add(24 * 60 * 60_000)))
                    }
                    _ => None,
                },
            );
            tx.execute(
                &format!("{clear},block_kind='backoff',retry_at_ms=?2,refusal_count=?3 WHERE release_id=?1"),
                params![release_id, retry, count],
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod account_retry_tests {
    use super::*;

    #[test]
    fn broca_samples_release_account_retry_is_bounded_and_persisted() {
        let body: Value = serde_json::from_slice(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-session-converting-1115/concurrency-full-0441.json"
        )))
        .unwrap();
        let reset = body["detail"]["resets_at_ms"].as_i64().unwrap();
        let now = 1_794_700_000_000;
        for (hint, count, expected) in [
            (Some(reset), 0, 1_794_700_030_000),
            (Some(now - 1), 0, now + 5_000),
            (Some(now), 2, now + 20_000),
            (Some(i64::MAX), 0, now + 86_400_000),
            (None, 0, now + 5_000),
        ] {
            let mut connection = rusqlite::Connection::open_in_memory().unwrap();
            connection
                .execute_batch(
                    "CREATE TABLE inbox_release (
                release_id TEXT PRIMARY KEY, block_kind TEXT, block_boot_id TEXT,
                block_activity_seq INTEGER, block_residence_epoch INTEGER,
                block_capabilities_json TEXT, retry_at_ms INTEGER, refusal_count INTEGER);",
                )
                .unwrap();
            connection.execute("INSERT INTO inbox_release(release_id,block_kind,refusal_count) VALUES('release','backoff',?1)", [count]).unwrap();
            let tx = connection.transaction().unwrap();
            let cause = hint.map_or(ReturnCause::Backoff, |retry_at_ms| ReturnCause::RetryAt {
                retry_at_ms,
            });
            record_block(&tx, "release", &cause, now).unwrap();
            let stored: (String, i64, i64) = tx.query_row("SELECT block_kind,retry_at_ms,refusal_count FROM inbox_release WHERE release_id='release'", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
            assert_eq!(stored, ("backoff".into(), expected, count + 1));
            tx.commit().unwrap();
        }
    }
}

/// Called by the store's receipt transaction, after the members were settled
/// and before the attempt is settled. It applies the release-record table's
/// `landed`, `unknown outcome` and `unsent return` columns:
/// - a landing of an attempt of this record that reached `sending` closes an
///   open or claimed record. For a landing of an earlier attempt (a stale
///   landing) the record's current attempt, if still `claimed` or `ready`, is
///   abandoned first. Members were settled by the receipt itself, per the
///   classification that earlier attempt stored;
/// - an unknown outcome of the current, sent attempt closes the record (its
///   members became `unconfirmed`);
/// - an unsent return of the current, sent attempt reopens the record with the
///   cause's block, or cancels it when a layer is active again;
/// - anything else is a no-op; a landing or unknown outcome a closed,
///   cancelled or open record cannot take is also logged as an alarm.
pub(super) fn on_receipt(
    tx: &Transaction<'_>,
    attempt: &attempt::ReceiptAttempt,
    outcome: &ReceiptOutcome,
    now: i64,
) -> rusqlite::Result<()> {
    if attempt.trigger != ClaimTrigger::Release {
        return Ok(());
    }
    let Some(release_id) = release_of(tx, &attempt.attempt_id)? else {
        return Ok(());
    };
    let Some(record) = load_release(tx, &release_id)? else {
        return Ok(());
    };
    let sent = attempt.sending_at_ms.is_some();
    let current = record.attempt_id.as_deref() == Some(attempt.attempt_id.as_str());
    match (record.state, outcome) {
        (ReleaseState::Open, ReceiptOutcome::Landed) if sent => {
            set_state(tx, &release_id, ReleaseState::Closed, now)?;
        }
        (ReleaseState::Open, ReceiptOutcome::Landed | ReceiptOutcome::Unknown) => {
            alarm(tx, &attempt.attempt_id, &release_id, now)?;
        }
        (ReleaseState::Claimed, ReceiptOutcome::Landed) if sent => {
            if !current {
                if let Some(current_id) = &record.attempt_id {
                    let phase = attempt::get_receipt_attempt(tx, current_id)?.map(|a| a.phase);
                    if matches!(phase, Some(AttemptPhase::Claimed | AttemptPhase::Ready)) {
                        attempt::abandon(tx, current_id, now)?;
                    }
                }
            }
            tx.execute(
                "UPDATE inbox_release SET attempt_id=?2 WHERE release_id=?1",
                params![release_id, attempt.attempt_id],
            )?;
            set_state(tx, &release_id, ReleaseState::Closed, now)?;
        }
        (ReleaseState::Claimed, ReceiptOutcome::Unknown) if sent && current => {
            set_state(tx, &release_id, ReleaseState::Closed, now)?;
        }
        (ReleaseState::Claimed, ReceiptOutcome::Unsent(cause)) if sent && current => {
            if claim::dnd_hold(tx, &InboxTarget::Head(record.agent_id.clone()))?.is_active() {
                set_state(tx, &release_id, ReleaseState::Cancelled, now)?;
            } else {
                record_block(tx, &release_id, cause, now)?;
                tx.execute(
                    "UPDATE inbox_release SET state='pending',attempt_id=NULL WHERE release_id=?1",
                    [&release_id],
                )?;
            }
        }
        (
            ReleaseState::Closed | ReleaseState::Cancelled,
            ReceiptOutcome::Landed | ReceiptOutcome::Unknown,
        ) => {
            alarm(tx, &attempt.attempt_id, &release_id, now)?;
        }
        // Receipts for an attempt that never reached `sending`, stale unknown
        // outcomes and stale or late unsent returns change nothing.
        (ReleaseState::Open, ReceiptOutcome::Unsent(_))
        | (ReleaseState::Claimed, _)
        | (ReleaseState::Closed | ReleaseState::Cancelled, ReceiptOutcome::Unsent(_)) => {}
    }
    Ok(())
}

/// Whether the record's own block still holds, clearing a block whose
/// condition has passed (a backoff keeps its count so it keeps doubling).
fn blocked(
    tx: &Transaction<'_>,
    record: &InboxRelease,
    epoch: i64,
    obs: &ActivityObservation,
    now: i64,
) -> rusqlite::Result<bool> {
    let Some(block) = &record.block else {
        return Ok(false);
    };
    let clear = block_cleared(block, epoch, obs, now);
    if clear && block.kind != "backoff" {
        record_block(tx, &record.release_id, &ReturnCause::Unblocked, now)?;
    }
    Ok(!clear)
}

fn block_cleared(block: &ReleaseBlock, epoch: i64, obs: &ActivityObservation, now: i64) -> bool {
    match block.kind.as_str() {
        "busy" => {
            obs.idle
                && (block.boot_id.as_deref() != Some(&obs.boot_id)
                    || block.activity_seq.is_some_and(|s| obs.sequence > s))
        }
        "capability" => {
            block.residence_epoch != Some(epoch)
                || block.capabilities.as_ref() != Some(&obs.capabilities)
        }
        "target_session_missing" => block.residence_epoch.is_some_and(|e| epoch > e),
        "backoff" => block.retry_at_ms.is_some_and(|at| now >= at),
        _ => false,
    }
}

/// The wire mode of a release: an idle start, or a send through the runner's queue.
fn release_mode(harness: &str) -> Option<&'static str> {
    match harness {
        "pi" => Some("now"),
        "opencode" => Some("prompt"),
        RUNNER_HEAD_ADAPTER => Some(RUNNER_HEAD_QUEUE),
        _ => None,
    }
}

impl AlfonsoCoreStore {
    /// One release record, with its members.
    pub fn inbox_release(&self, release_id: &str) -> Result<Option<InboxRelease>, CoreStoreError> {
        self.with_read(|c| load_release(c, release_id))
    }

    /// Every release record of one head, oldest first.
    pub fn inbox_releases(&self, agent_id: &str) -> Result<Vec<InboxRelease>, CoreStoreError> {
        self.with_read(|c| releases_where(c, "agent_id=?1", agent_id))
    }

    /// Records waiting for their release claim, oldest first.
    pub fn inbox_open_releases(&self) -> Result<Vec<InboxRelease>, CoreStoreError> {
        self.with_read(|c| releases_where(c, "state=?1", ReleaseState::Open.stored()))
    }

    pub fn inbox_open_releases_for(&self, head: &str) -> Result<Vec<InboxRelease>, CoreStoreError> {
        self.with_inbox_reader("open_head_releases", |c| {
            releases_where(c, "agent_id=?1 AND state='pending'", head)
        })
    }

    /// Read the members for release policy, without stale continuations. A
    /// legacy cohort left without a wake by that exclusion is closed under the
    /// writer after rechecking. `None` means no release to plan. Call with an
    /// open record when evaluating it, before host, quiet-hours or pool reads;
    /// use the returned members for policy instead of loading them again.
    /// The release claim still rechecks the cohort in its own transaction.
    pub fn inbox_release_preflight(
        &self,
        record: &InboxRelease,
        now: i64,
    ) -> Result<Option<Vec<InboxItem>>, CoreStoreError> {
        let (items, lost_wake) = self.with_inbox_reader("release_preflight", |c| {
            release_policy_members(c, record, self.mail_assignments_are_current(), now, None)
        })?;
        if !lost_wake {
            return Ok(Some(items));
        }
        self.with_inbox_writer("release_preflight_close", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(fresh) =
                load_release(&tx, &record.release_id)?.filter(|r| r.state == ReleaseState::Open)
            else {
                return Ok(None);
            };
            if crate::agent_move::frozen(&tx, &fresh.agent_id)? {
                return Ok(None);
            }
            super::account_continuation::withdraw_superseded(&tx, &fresh.agent_id, now)?;
            let (items, lost_wake) = release_policy_members(
                &tx,
                &fresh,
                self.mail_assignments_are_current(),
                now,
                Some(&tx),
            )?;
            if lost_wake {
                set_state(&tx, &fresh.release_id, ReleaseState::Closed, now)?;
            }
            tx.commit()?;
            Ok((!lost_wake).then_some(items))
        })
    }

    /// The release record `attempt_id` was made for, if it is a release attempt.
    pub fn inbox_release_of_attempt(
        &self,
        attempt_id: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| release_of(c, attempt_id))
    }

    /// The release claim. In one transaction it commits overdue expiry writes,
    /// then, for an open record:
    /// - refuses while a layer is active for the head, on a residence epoch
    ///   mismatch, or for a residence with no release mode;
    /// - closes the record with no turn when no member is still pending, or
    ///   when an older binary reserved an episode with no wake member;
    /// - respects the current runner's head-wide refusal or account delay;
    /// - refuses while an earlier unsent release awaits a newer idle reading,
    ///   a capability/residence change, or its retry time; a locally hosted head
    ///   must also be idle;
    /// - revalidates each member: one no longer pending is skipped, a notice
    ///   the head already read retires, an expired one retires as `expired`, one
    ///   failing currentness retires as `obsolete`, and a room fold with no free
    ///   post is skipped. Due-ness,
    ///   policy readiness, members' own claim blocks and the DND gate are not
    ///   applied;
    /// - closes the record with no turn when nothing remains, else moves the
    ///   remaining members to `in_flight` under a new `release` attempt (room
    ///   folds snapshotted as at any claim) and the record to claimed.
    ///
    /// Two concurrent claimers cannot both claim: the record's move from open
    /// to claimed is a compare-and-set inside this immediate transaction.
    pub fn inbox_release_claim(
        &self,
        request: &ReleaseClaim,
    ) -> Result<ReleaseClaimReply, CoreStoreError> {
        self.inbox_release_claim_inner(request, None, false)
    }

    pub fn inbox_release_claim_with_account_check(
        &self,
        request: &ReleaseClaim,
        checked: Option<&super::account_gate::AccountCheckSnapshot>,
    ) -> Result<ReleaseClaimReply, CoreStoreError> {
        self.inbox_release_claim_inner(request, checked, false)
    }

    pub fn inbox_release_claim_with_head_catalog(
        &self,
        request: &ReleaseClaim,
        checked: Option<&super::account_gate::AccountCheckSnapshot>,
    ) -> Result<ReleaseClaimReply, CoreStoreError> {
        self.inbox_release_claim_inner(request, checked, true)
    }

    fn inbox_release_claim_inner(
        &self,
        request: &ReleaseClaim,
        checked: Option<&super::account_gate::AccountCheckSnapshot>,
        catalog_enabled: bool,
    ) -> Result<ReleaseClaimReply, CoreStoreError> {
        self.with_inbox_writer("release_claim", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let now = request.now_ms;
            claim::expire_dnd(&tx, now)?;
            let reply = claim_tx(
                &tx,
                request,
                now,
                self.inbox_account_gate_enabled(),
                checked,
                catalog_enabled,
                &self.head_availability,
                self.mail_assignments_are_current(),
            )?;
            tx.commit()?;
            Ok(reply)
        })
    }
}

// Non-account members retain their existing policy and ordering. An account
// continuation must still be pending and current even to affect quiet hours.
fn release_policy_members(
    c: &Connection,
    record: &InboxRelease,
    mail_assignments_current: bool,
    now: i64,
    cleanup: Option<&Transaction<'_>>,
) -> rusqlite::Result<(Vec<InboxItem>, bool)> {
    let mut items = Vec::new();
    let mut continuation = None;
    let mut excluded = false;
    for id in &record.members {
        let Some(item) = load_item(c, id)? else {
            continue;
        };
        if !crate::mail_notice::check_item(c, &item, mail_assignments_current, now, cleanup)? {
            excluded = true;
            continue;
        }
        if item.family == super::account_continuation::FAMILY {
            if continuation.is_none() {
                continuation = Some(super::account_continuation::AccountContinuations::load(
                    c,
                    &record.agent_id,
                )?);
            }
            if continuation
                .as_ref()
                .and_then(|current| current.pending_claimable())
                != Some(id.as_str())
            {
                excluded = true;
                continue;
            }
        }
        items.push(item);
    }
    let lost_wake = excluded
        && !items.iter().any(|item| {
            item.state == ItemState::Pending
                && item.target == InboxTarget::Head(record.agent_id.clone())
                && item.notice.attention == Attention::Wake
        });
    Ok((items, lost_wake))
}

fn claim_tx(
    tx: &Transaction<'_>,
    request: &ReleaseClaim,
    now: i64,
    gate: bool,
    checked: Option<&super::account_gate::AccountCheckSnapshot>,
    catalog_enabled: bool,
    availability: &crate::head_availability::Availability,
    mail_assignments_current: bool,
) -> rusqlite::Result<ReleaseClaimReply> {
    let Some(record) = load_release(tx, &request.release_id)? else {
        return Ok(ReleaseClaimReply::NotOpen);
    };
    if record.state != ReleaseState::Open {
        return Ok(ReleaseClaimReply::NotOpen);
    }
    if crate::fonso_admission::wait(tx, &record.agent_id)?.is_some() {
        return Ok(ReleaseClaimReply::Busy);
    }
    let target = InboxTarget::Head(record.agent_id.clone());
    if crate::agent_move::frozen(tx, &record.agent_id)? {
        return Ok(ReleaseClaimReply::Busy);
    }
    super::account_continuation::withdraw_superseded(tx, &record.agent_id, now)?;
    let (members, lost_wake) =
        release_policy_members(tx, &record, mail_assignments_current, now, Some(tx))?;
    if lost_wake {
        set_state(tx, &record.release_id, ReleaseState::Closed, now)?;
        return Ok(ReleaseClaimReply::Closed);
    }
    if claim::dnd_hold(tx, &target)?.is_active() {
        return Ok(ReleaseClaimReply::DndActive);
    }
    let Some((epoch, harness, address)) = claim::residence(tx, &target)? else {
        return Ok(ReleaseClaimReply::Unavailable);
    };
    if epoch != request.expected_residence_epoch {
        return Ok(ReleaseClaimReply::EpochMismatch);
    }
    let Some(mode) = release_mode(&harness) else {
        return Ok(ReleaseClaimReply::Unavailable);
    };
    let mut pending = Vec::new();
    let mut has_wake_member = false;
    for item in members {
        has_wake_member |= item.notice.attention == Attention::Wake;
        if item.state == ItemState::Pending && item.target == target {
            pending.push(item);
        }
    }
    // Older binaries reserved quiet-only cohorts too. Closing their records
    // frees the members without allocating a release attempt.
    if pending.is_empty() || !has_wake_member {
        set_state(tx, &record.release_id, ReleaseState::Closed, now)?;
        return Ok(ReleaseClaimReply::Closed);
    }
    // All pending members were checked against this same target. Unlike their
    // individual claim blocks, the head's refusal still applies after a hold.
    if harness == RUNNER_HEAD_ADAPTER
        && super::runner_head_refusals::head_blocked(tx, &pending[0].item_id, now)?
    {
        return Ok(ReleaseClaimReply::Blocked);
    }
    if blocked(tx, &record, epoch, &request.observation, now)? {
        return Ok(ReleaseClaimReply::Blocked);
    }
    let wait = if gate {
        super::account_gate::load(tx, &record.agent_id)?
    } else {
        None
    };
    let required_account_continuation = match (wait.as_ref(), checked) {
        (Some(wait), Some(checked))
            if wait.permits(checked, now)
                && (wait.pending.is_none()
                    || wait.release.as_deref() == Some(&record.release_id)) =>
        {
            wait.pending.clone()
        }
        (None, None) => None,
        _ => return Ok(ReleaseClaimReply::Blocked),
    };
    // A runner queues behind a running turn and starts an idle head, so its
    // release does not need a local idle observation.
    if !request.observation.idle && harness != RUNNER_HEAD_ADAPTER {
        return Ok(ReleaseClaimReply::Busy);
    }
    let mut head_is_cut_off = false;
    let mut items = Vec::new();
    for item in pending {
        if let Some(required) = &required_account_continuation {
            if item.item_id != *required
                && (super::runner_delivery::carries_person_words(&item.family)
                    || crate::awaited_work::delivery::has_notice_record(&item)
                    || item.source["file_parts"]
                        .as_array()
                        .is_some_and(|parts| !parts.is_empty()))
            {
                continue;
            }
        }
        if super::read::read_satisfies_delivery(&item) {
            super::read::retire_read(tx, &item, now)?;
            continue;
        }
        if super::dnd::expiry_passed(tx, &item, now, Some(availability))? {
            attempt::retire(tx, &item, "expired", now)?;
            continue;
        }
        if !claim::current(tx, &item)? {
            attempt::retire(tx, &item, "obsolete", now)?;
            continue;
        }
        if super::restart_cut::starts_only_an_idle_head(&item.family) {
            use super::restart_cut::Admission;
            match super::restart_cut::admission(tx, &item, false, &[], now)? {
                Admission::Send => {}
                // Another member starts the turn, or an earlier send does.
                Admission::Wait(_) => {
                    head_is_cut_off = true;
                    continue;
                }
                Admission::TooOld => {
                    attempt::retire(tx, &item, "expired", now)?;
                    continue;
                }
            }
        }
        if let Some(reason) = fold::settled_reason(tx, &item)? {
            attempt::retire(tx, &item, reason, now)?;
            continue;
        }
        if !fold::has_free(tx, &item)? {
            continue;
        }
        items.push(item);
    }
    let catalog =
        super::head_catalog::admission(tx, &target, &harness, epoch, &address, catalog_enabled)?;
    if matches!(
        catalog,
        super::head_catalog::Admission::Blocked | super::head_catalog::Admission::Continuation(_)
    ) {
        return Ok(ReleaseClaimReply::Blocked);
    }
    items.retain(|item| catalog.permits(item));
    items.sort_by_key(|item| {
        (
            required_account_continuation.as_deref() != Some(item.item_id.as_str()),
            item.notice.attention != Attention::Wake,
            item.notice.deliver_after_ms.unwrap_or(0),
            item.insert_seq,
        )
    });
    let mut folds_seen = std::collections::HashSet::new();
    let mut ordered = Vec::new();
    for item in items {
        if let Some(key) = fold::reservation_key(&item)? {
            if !folds_seen.insert(key) {
                continue;
            }
        }
        ordered.push(item);
    }
    if required_account_continuation
        .as_ref()
        .is_some_and(|id| !ordered.iter().any(|item| item.item_id == *id))
    {
        return Ok(ReleaseClaimReply::Blocked);
    }
    // An expired or superseded wake must not leave a runner release that
    // starts a turn solely for its surviving ride members. Closing the record
    // leaves those members pending for the next wake-anchored delivery.
    if ordered.is_empty()
        || (harness == RUNNER_HEAD_ADAPTER
            && !ordered
                .iter()
                .any(|item| item.notice.attention == Attention::Wake))
    {
        set_state(tx, &record.release_id, ReleaseState::Closed, now)?;
        return Ok(ReleaseClaimReply::Closed);
    }
    // As in a claim: the head stands still until these items start its turn.
    if harness == RUNNER_HEAD_ADAPTER && !head_is_cut_off {
        if let Some(at) =
            super::runner_head_queue::idle_coalescing_deadline(tx, &target, epoch, &ordered, now)?
        {
            return Ok(ReleaseClaimReply::CoalescingUntil(at));
        }
    }
    let changed = tx.execute(
        "UPDATE inbox_release SET state='in_flight',attempt_id=NULL WHERE release_id=?1 AND state='pending'",
        [&record.release_id],
    )?;
    if changed == 0 {
        return Ok(ReleaseClaimReply::NotOpen);
    }
    let id = format!("inbox-{}", mint_id(tx, "attempt")?);
    let send = super::send_id::mint(tx, &ordered)?;
    tx.execute(
        "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
         residence_epoch,delivery_mode,phase,release_id,created_at_ms)
         VALUES(?1,?2,'head',?3,'release',?4,?5,?6,?7,'claimed',?8,?9)",
        params![
            id,
            send,
            record.agent_id,
            harness,
            encode(&address)?,
            epoch,
            mode,
            record.release_id,
            now
        ],
    )?;
    tx.execute(
        "UPDATE inbox_release SET attempt_id=?2 WHERE release_id=?1",
        params![record.release_id, id],
    )?;
    // Nothing changes the selected hold between the gate and this binding:
    // both use the same writer. A failed bind must roll the entire claim back.
    if !catalog.bind(tx, &id, &send, now)? {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    let mut folds = Vec::new();
    let mut claimed = Vec::new();
    for (ordinal, item) in ordered.into_iter().enumerate() {
        let moved = tx.execute(
            "UPDATE inbox_item SET state='in_flight',attempt_id=?2 WHERE item_id=?1 AND state='pending'",
            params![item.item_id, id],
        )?;
        if moved == 0 {
            continue;
        }
        let snapshot = fold::reserve(tx, &item, &id)?;
        tx.execute(
            "INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,fold_snapshot_json) VALUES(?1,?2,?3,?4)",
            params![id, item.item_id, ordinal as i64, snapshot.as_ref().map(encode).transpose()?],
        )?;
        folds.extend(snapshot);
        claimed.push(item.claimed_by(&id));
    }
    let attempt = attempt::get_attempt(tx, &id)?.expect("created release attempt exists");
    Ok(ReleaseClaimReply::Claimed(ClaimedInbox {
        attempt,
        items: claimed,
        folds,
        force_plain_runner_queue: false,
        required_account_continuation,
        checked_account_wait: checked.cloned(),
    }))
}
