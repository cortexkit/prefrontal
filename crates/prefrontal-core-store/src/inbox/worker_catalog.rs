//! Holds on a worker's inbox deliveries while the runner's model catalog is
//! withdrawn. A hold lives under [`WORKER_CATALOG_PROGRESS_KEY`] in the task's
//! progress and contains policy fields only. The inbox keeps the items, and a
//! refused attempt keeps its own proof and recorded request.
//!
//! The caller computes the policy outside the writer, as it does for head
//! holds. Every change here compares the whole stored hold first, so an answer
//! about an older send or an older check changes nothing.
//!
//! A hold is keyed by the worker task and applies to the session it was
//! recorded for. It stops applying once none of its items is still waiting or
//! in delivery.

#[cfg(test)]
mod tests;

pub use super::head_catalog::{
    HeadCatalogChange as WorkerCatalogChange, HeadCatalogPolicyRecord as WorkerCatalogPolicyRecord,
    HeadCatalogRefusal as WorkerCatalogRefusal, HeadCatalogRefusalProof as WorkerCatalogProof,
    HeadCatalogState as WorkerCatalogState,
};
use super::{
    attempt::{self, AttemptPhase, InboxAttempt, ReceiptOutcome, ReturnCause},
    claim, encode, head_catalog, InboxTarget,
};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

pub const WORKER_CATALOG_PROGRESS_KEY: &str = "workerInboxCatalog";
const VERSION: i64 = 1;
const BROCA: &str = "broca";

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerCatalogHold {
    /// The row's own key, filled in on load rather than stored twice.
    #[serde(skip)]
    pub task_id: String,
    pub session: String,
    pub policy: WorkerCatalogPolicyRecord,
    pub triggering_attempt_id: Option<String>,
    /// The one attempt this hold's release went to. While the hold is waiting,
    /// this names an attempt whose first call is still unresolved.
    pub claimed_attempt_id: Option<String>,
    pub claimed_send_id: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

impl WorkerCatalogHold {
    /// False means keep the hold but do not schedule or dispatch it.
    pub fn snapshot_supported(&self) -> bool {
        self.policy.supported()
    }

    fn bound_to(&self, attempt: &InboxAttempt) -> bool {
        self.claimed_attempt_id.as_deref() == Some(&attempt.attempt_id)
            && self.claimed_send_id.as_deref() == Some(&attempt.send_id)
    }
}

/// How the send a hold was bound to ended.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkerCatalogDisposition {
    DeliveredTurn {
        run_id: String,
        episode: WorkerCatalogPolicyRecord,
    },
    /// The input landed, but not as a turn this hold can follow.
    Delivered,
    Unknown,
    FinalUnknown,
}

/// One sent attempt, as the run lifecycle needs it to find who owns a stop.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerCatalogAttempt {
    pub attempt: InboxAttempt,
    /// The runner proved this send was not delivered.
    pub refused: bool,
    /// The send belongs to a catalog hold.
    pub held: bool,
    /// Its items were not given up: they landed or are still unresolved.
    pub open: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
struct Holds {
    version: i64,
    /// Input that was not delivered. The only hold that blocks a claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending: Option<WorkerCatalogHold>,
    /// The turn a released send started. Its backoff continues if that turn
    /// stops for the same reason before it completes a step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    episode: Option<WorkerCatalogHold>,
}

enum Stored {
    Readable(Holds),
    /// A later version or damaged JSON. It keeps the worker's input held.
    Unreadable,
}

fn stored(c: &Connection, task_id: &str) -> rusqlite::Result<Option<(Stored, String)>> {
    let row = c
        .prepare_cached(
            "SELECT CASE WHEN json_valid(progress_json)
                THEN json_extract(progress_json,'$.workerInboxCatalog') END,coalesce(session_id,'')
             FROM manager_task WHERE background_task_id=?1",
        )?
        .query_row([task_id], |r| {
            Ok((r.get::<_, Option<String>>(0)?, r.get::<_, String>(1)?))
        })
        .optional()?;
    let Some((raw, session)) = row else {
        return Ok(None);
    };
    let Some(raw) = raw else {
        return Ok(Some((Stored::Readable(Holds::default()), session)));
    };
    let holds = serde_json::from_str::<Holds>(&raw)
        .ok()
        .filter(|holds| holds.version == VERSION);
    let Some(mut holds) = holds else {
        static REPORTED: std::sync::Once = std::sync::Once::new();
        REPORTED.call_once(|| {
            tracing::warn!(
                task_id,
                "worker catalog hold is unreadable; its input stays held"
            );
        });
        return Ok(Some((Stored::Unreadable, session)));
    };
    for hold in [&mut holds.pending, &mut holds.episode]
        .into_iter()
        .flatten()
    {
        hold.task_id = task_id.to_owned();
    }
    Ok(Some((Stored::Readable(holds), session)))
}

/// Write the task's holds. The row version advances so that a writer holding an
/// older copy of the progress cannot put it back. A follow-up launch in
/// progress is fenced on that version too, and this write is part of the
/// launch, so its fence advances with it.
fn save(tx: &Transaction<'_>, task_id: &str, holds: &Holds, now: i64) -> rusqlite::Result<()> {
    let value = (holds.pending.is_some() || holds.episode.is_some())
        .then(|| {
            encode(&Holds {
                version: VERSION,
                ..holds.clone()
            })
        })
        .transpose()?;
    let old: Option<i64> = tx
        .query_row(
            "SELECT row_version FROM manager_task WHERE background_task_id=?1",
            [task_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(old) = old else {
        return Ok(());
    };
    tx.execute(
        "UPDATE manager_task SET progress_json=CASE WHEN ?2 IS NULL
                THEN json_remove(CASE WHEN json_valid(progress_json) THEN progress_json ELSE '{}' END,'$.workerInboxCatalog')
                ELSE json_set(CASE WHEN json_valid(progress_json) THEN progress_json ELSE '{}' END,'$.workerInboxCatalog',json(?2)) END,
            row_version=row_version+1,time_updated=MAX(time_updated,?3) WHERE background_task_id=?1",
        params![task_id, value, now],
    )?;
    tx.execute(
        "UPDATE inbox_attempt SET task_row_version=?2 WHERE target_kind='worker' AND target_id=?1
            AND trigger='follow_up' AND phase IN ('claimed','ready','sending') AND task_row_version=?3",
        params![task_id, old + 1, old],
    )?;
    Ok(())
}

/// Restoring a refused follow-up launch puts back the task's earlier progress.
/// The holds are newer than that copy, so carry them over it.
pub(super) fn keep_across_restore(
    tx: &Transaction<'_>,
    task_id: &str,
    now: i64,
    restore: impl FnOnce() -> rusqlite::Result<bool>,
) -> rusqlite::Result<bool> {
    let before = stored(tx, task_id)?;
    let restored = restore()?;
    if let Some((Stored::Readable(before), _)) = before {
        let restored_holds = match stored(tx, task_id)? {
            Some((Stored::Readable(holds), _)) => holds,
            _ => Holds::default(),
        };
        if (&before.pending, &before.episode) != (&restored_holds.pending, &restored_holds.episode)
        {
            save(tx, task_id, &before, now)?;
        }
    }
    Ok(restored)
}

fn target(task_id: &str) -> InboxTarget {
    InboxTarget::Worker(task_id.to_owned())
}

/// The input hold that applies to the worker's current session, if any.
fn pending(c: &Connection, task_id: &str) -> rusqlite::Result<Option<WorkerCatalogHold>> {
    let Some((Stored::Readable(holds), session)) = stored(c, task_id)? else {
        return Ok(None);
    };
    let Some(hold) = holds.pending.filter(|hold| hold.session == session) else {
        return Ok(None);
    };
    Ok(head_catalog::holds_items(c, &hold.policy.hold_id, &target(task_id))?.then_some(hold))
}

/// Delete an input hold that no longer applies, so that it cannot outlive its
/// items in the task's progress.
pub(super) fn prune(tx: &Transaction<'_>, target: &InboxTarget, now: i64) -> rusqlite::Result<()> {
    let InboxTarget::Worker(task_id) = target else {
        return Ok(());
    };
    let Some((Stored::Readable(mut holds), _)) = stored(tx, task_id)? else {
        return Ok(());
    };
    if holds.pending.is_some() && pending(tx, task_id)?.is_none() {
        holds.pending = None;
        save(tx, task_id, &holds, now)?;
    }
    Ok(())
}

pub(super) enum Admission {
    Ordinary,
    Blocked,
    Released(WorkerCatalogHold),
}

impl Admission {
    pub(super) fn blocks(&self) -> bool {
        matches!(self, Self::Blocked)
    }

    /// Give the released hold to this attempt, in its claim transaction.
    pub(super) fn bind(
        self,
        tx: &Transaction<'_>,
        attempt_id: &str,
        send_id: &str,
        now: i64,
    ) -> rusqlite::Result<bool> {
        let mut hold = match self {
            Self::Ordinary => return Ok(true),
            Self::Blocked => return Ok(false),
            Self::Released(hold) => hold,
        };
        let hold_id = hold.policy.hold_id.clone();
        let task_id = hold.task_id.clone();
        let expected = hold.clone();
        hold.claimed_attempt_id = Some(attempt_id.to_owned());
        hold.claimed_send_id = Some(send_id.to_owned());
        hold.updated_at_ms = now;
        if !replace(tx, &task_id, &expected, Some(hold), now)? {
            return Ok(false);
        }
        tx.execute(
            "UPDATE inbox_attempt SET catalog_hold_id=?2 WHERE attempt_id=?1",
            params![attempt_id, hold_id],
        )?;
        Ok(true)
    }
}

pub(super) fn admission(
    c: &Connection,
    target: &InboxTarget,
    enabled: bool,
) -> rusqlite::Result<Admission> {
    let InboxTarget::Worker(task_id) = target else {
        return Ok(Admission::Ordinary);
    };
    if matches!(stored(c, task_id)?, Some((Stored::Unreadable, _))) {
        return Ok(Admission::Blocked);
    }
    let Some(hold) = pending(c, task_id)? else {
        return Ok(Admission::Ordinary);
    };
    Ok(
        if enabled
            && hold.snapshot_supported()
            && hold.policy.state == WorkerCatalogState::Released
            && hold.claimed_attempt_id.is_none()
        {
            Admission::Released(hold)
        } else {
            Admission::Blocked
        },
    )
}

/// Whether a prepared attempt may still go out. Another attempt's refusal can
/// start a hold between this one's claim and its dispatch.
pub(super) fn can_dispatch(
    c: &Connection,
    attempt: &InboxAttempt,
    enabled: bool,
    now: i64,
) -> rusqlite::Result<bool> {
    let InboxTarget::Worker(task_id) = &attempt.target else {
        return Ok(true);
    };
    if matches!(stored(c, task_id)?, Some((Stored::Unreadable, _))) {
        return Ok(false);
    }
    let Some(hold) = pending(c, task_id)? else {
        return c.query_row(
            "SELECT catalog_hold_id IS NULL FROM inbox_attempt WHERE attempt_id=?1",
            [&attempt.attempt_id],
            |r| r.get(0),
        );
    };
    Ok(enabled
        && hold.snapshot_supported()
        && hold.policy.state == WorkerCatalogState::Released
        && hold.bound_to(attempt)
        && head_catalog::members_sendable(c, &attempt.attempt_id, now, None)?)
}

/// Compare the whole pending hold, then replace or delete it.
fn replace(
    tx: &Transaction<'_>,
    task_id: &str,
    expected: &WorkerCatalogHold,
    next: Option<WorkerCatalogHold>,
    now: i64,
) -> rusqlite::Result<bool> {
    let Some((Stored::Readable(mut holds), _)) = stored(tx, task_id)? else {
        return Ok(false);
    };
    if holds.pending.as_ref() != Some(expected) {
        return Ok(false);
    }
    holds.pending = next;
    save(tx, task_id, &holds, now)?;
    Ok(true)
}

/// The attempt never went out, so its released hold can take the next claim.
pub(super) fn unbind(tx: &Transaction<'_>, attempt_id: &str, now: i64) -> rusqlite::Result<()> {
    let task_id: Option<String> = tx
        .query_row(
            "SELECT target_id FROM inbox_attempt WHERE attempt_id=?1 AND target_kind='worker'
                AND catalog_hold_id IS NOT NULL",
            [attempt_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(task_id) = task_id else {
        return Ok(());
    };
    let Some((Stored::Readable(mut holds), _)) = stored(tx, &task_id)? else {
        return Ok(());
    };
    let Some(hold) = holds.pending.as_mut().filter(|hold| {
        hold.claimed_attempt_id.as_deref() == Some(attempt_id)
            && hold.policy.state == WorkerCatalogState::Released
    }) else {
        return Ok(());
    };
    hold.claimed_attempt_id = None;
    hold.claimed_send_id = None;
    hold.updated_at_ms = now;
    save(tx, &task_id, &holds, now)
}

/// The attempt an answer is about, if its worker still has the session the
/// send went to.
fn sent_attempt(
    c: &Connection,
    attempt_id: &str,
    send_id: &str,
) -> rusqlite::Result<Option<(InboxAttempt, String, String)>> {
    let Some(sent) = attempt::get_attempt(c, attempt_id)? else {
        return Ok(None);
    };
    let InboxTarget::Worker(task_id) = &sent.target else {
        return Ok(None);
    };
    if sent.adapter != BROCA || sent.sending_at_ms.is_none() || sent.send_id != send_id {
        return Ok(None);
    }
    let task_id = task_id.clone();
    let session: Option<String> = c
        .query_row(
            "SELECT session_id FROM manager_task WHERE background_task_id=?1",
            [&task_id],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    let Some(session) = session.filter(|session| {
        crate::address_value_session(&sent.address)
            .is_some_and(|address| address.as_str() == session)
    }) else {
        return Ok(None);
    };
    Ok(Some((sent, task_id, session)))
}

/// Whether the attempt went to the residence the worker still has.
fn same_residence(c: &Connection, sent: &InboxAttempt) -> rusqlite::Result<bool> {
    Ok(claim::residence(c, &sent.target)?
        == Some((
            sent.residence_epoch,
            sent.adapter.clone(),
            sent.address.clone(),
        )))
}

fn writer_tx(c: &Connection) -> rusqlite::Result<crate::board_generations::BoardTransaction<'_>> {
    crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)
}

impl AlfonsoCoreStore {
    /// The input hold that applies to `task_id` now.
    pub fn inbox_worker_catalog_hold(
        &self,
        task_id: &str,
    ) -> Result<Option<WorkerCatalogHold>, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_hold", |c| pending(c, task_id))
    }

    /// Whether a hold keeps this worker's inbox from being claimed.
    pub fn inbox_worker_catalog_blocks(
        &self,
        task_id: &str,
        enabled: bool,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_blocks", |c| {
            Ok(admission(c, &target(task_id), enabled)?.blocks())
        })
    }

    /// The turn a released send started, for the run lifecycle to continue its
    /// backoff if that turn stops for the same reason.
    pub fn inbox_worker_catalog_episode(
        &self,
        task_id: &str,
    ) -> Result<Option<WorkerCatalogHold>, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_episode", |c| {
            Ok(match stored(c, task_id)? {
                Some((Stored::Readable(holds), session)) => {
                    holds.episode.filter(|hold| hold.session == session)
                }
                _ => None,
            })
        })
    }

    /// Input holds whose worker could take a delivery now. A paused or busy
    /// owner boundary keeps its hold, without trust checks, until it reopens.
    pub fn inbox_worker_catalog_holds(&self) -> Result<Vec<WorkerCatalogHold>, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_holds", |c| {
            let tasks = self.read_undelivered_inbox(
                "SELECT DISTINCT i.target_id FROM inbox_item i INDEXED BY inbox_item_undelivered_state_idx
                 WHERE i.state IN ('pending','in_flight','unconfirmed') AND i.target_kind='worker'",
                |sql| {
                    c.prepare_cached(sql)?
                        .query_map([], |r| r.get::<_, String>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()
                },
            )?;
            let mut holds = Vec::new();
            for task_id in tasks {
                if let Some(hold) = pending(c, &task_id)? {
                    if release_eligible(c, &task_id)? {
                        holds.push(hold);
                    }
                }
            }
            Ok(holds)
        })
    }

    /// The hold `attempt_id` was released from, or that its repeat started.
    pub fn inbox_worker_catalog_bound_hold(
        &self,
        attempt_id: &str,
    ) -> Result<Option<WorkerCatalogHold>, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_bound", |c| {
            let Some(attempt) = attempt::get_attempt(c, attempt_id)? else {
                return Ok(None);
            };
            let InboxTarget::Worker(task_id) = &attempt.target else {
                return Ok(None);
            };
            Ok(pending(c, task_id)?.filter(|hold| hold.bound_to(&attempt)))
        })
    }

    pub fn inbox_worker_catalog_can_dispatch(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_dispatch", |c| {
            match attempt::get_attempt(c, attempt_id)? {
                Some(attempt) => can_dispatch(c, &attempt, true, now),
                None => Ok(false),
            }
        })
    }

    /// Whether the recorded request may be sent again under its own send ID:
    /// the send is unresolved, nothing shows the runner accepted it, and the
    /// worker, its residence and the items are unchanged.
    pub fn inbox_worker_catalog_repeatable(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_repeatable", |c| {
            let Some(sent) = attempt::get_attempt(c, attempt_id)? else {
                return Ok(false);
            };
            Ok(sent.phase == AttemptPhase::Sending
                && !sent.body_cleared
                && !accepted(c, &sent)?
                && same_residence(c, &sent)?
                && head_catalog::members_sendable(c, attempt_id, now, None)?)
        })
    }

    /// The attempt that sent `send_id` to this worker.
    pub fn inbox_worker_catalog_attempt(
        &self,
        task_id: &str,
        send_id: &str,
    ) -> Result<Option<WorkerCatalogAttempt>, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_attempt", |c| {
            Ok(attempts(
                c,
                "SELECT attempt_id FROM inbox_attempt WHERE send_id=?2
                    AND target_kind='worker' AND target_id=?1 AND adapter='broca'",
                [task_id, send_id],
            )?
            .pop())
        })
    }

    /// Attempts that may have started `run_id`: the one recorded for it, or
    /// else those whose outcome is still open.
    pub fn inbox_worker_catalog_run_candidates(
        &self,
        task_id: &str,
        run_id: &str,
    ) -> Result<Vec<WorkerCatalogAttempt>, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_run_candidates", |c| {
            let recorded = attempts(
                c,
                "SELECT attempt_id FROM inbox_attempt INDEXED BY inbox_attempt_target
                 WHERE target_kind='worker' AND target_id=?1 AND adapter='broca'
                    AND sending_at_ms IS NOT NULL AND runner_run_id=?2
                 ORDER BY created_at_ms DESC,attempt_id DESC LIMIT 1",
                [task_id, run_id],
            )?;
            if !recorded.is_empty() {
                return Ok(recorded);
            }
            attempts(
                c,
                "SELECT DISTINCT a.attempt_id FROM inbox_item i INDEXED BY inbox_item_due
                 JOIN inbox_attempt a USING(attempt_id)
                 WHERE i.target_kind='worker' AND i.target_id=?1 AND i.state IN ('in_flight','unconfirmed')
                    AND a.adapter='broca' AND a.sending_at_ms IS NOT NULL
                    AND (a.runner_run_id IS NULL OR a.runner_run_id=?2)
                 ORDER BY a.created_at_ms,a.attempt_id",
                [task_id, run_id],
            )
        })
    }

    /// Whether this unresolved send waits on, or was refused into, a hold.
    pub fn inbox_worker_catalog_owns_send(&self, attempt_id: &str) -> Result<bool, CoreStoreError> {
        self.with_inbox_reader("worker_catalog_owns_send", |c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_attempt WHERE attempt_id=?1 AND target_kind='worker'
                    AND catalog_hold_id IS NOT NULL)",
                [attempt_id],
                |r| r.get(0),
            )
        })
    }

    pub fn inbox_worker_catalog_attempt_proof(
        &self,
        attempt_id: &str,
    ) -> Result<Option<WorkerCatalogRefusal>, CoreStoreError> {
        self.inbox_head_catalog_attempt_proof(attempt_id)
    }

    pub fn inbox_worker_submission(&self, id: &str) -> Result<Option<String>, CoreStoreError> {
        self.inbox_runner_head_submission(id)
    }

    /// Remember that the runner accepted this send, so it is never repeated.
    /// False means the answer names another submission or run.
    pub fn inbox_worker_catalog_record_admission(
        &self,
        attempt_id: &str,
        send_id: &str,
        submission: Option<&str>,
        run: Option<&str>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("worker_catalog_admission", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if sent_attempt(&tx, attempt_id, send_id)?.is_none()
                || head_catalog::proven_refused(&tx, attempt_id)?
                || !head_catalog::record_admission(&tx, attempt_id, submission, run)?
            {
                return Ok(false);
            }
            attempt::stamp_returned_with_outcome(&tx, attempt_id, now);
            tx.commit()?;
            Ok(true)
        })
    }

    /// Settle a proven refusal: keep its proof with the attempt, return the
    /// items and record the hold, in one transaction. A refused repeat whose
    /// first call is unresolved records the hold and leaves the attempt open.
    /// A refusal of a send this hold was not released to returns its items
    /// without changing the hold.
    pub fn inbox_worker_catalog_refused(
        &self,
        attempt_id: &str,
        refusal: &WorkerCatalogRefusal,
        expected: Option<&WorkerCatalogHold>,
        waiting: &WorkerCatalogPolicyRecord,
        earlier_call_unresolved: bool,
        now: i64,
    ) -> Result<WorkerCatalogChange, CoreStoreError> {
        use WorkerCatalogChange::*;
        self.with_inbox_writer("worker_catalog_refusal", |c| {
            let tx = writer_tx(c)?;
            let Some((sent, task_id, session)) = sent_attempt(&tx, attempt_id, &refusal.send_id)?
            else {
                return Ok(Stale);
            };
            let run = match head_catalog::refused_run(&tx, &sent, refusal, earlier_call_unresolved)?
            {
                Ok(run) => run.map(str::to_owned),
                Err(change) => return Ok(change),
            };
            let current = pending(&tx, &task_id)?;
            let bound = current.as_ref().filter(|hold| hold.bound_to(&sent));
            if bound != expected {
                return Ok(Stale);
            }
            let delayed_original = bound.is_some_and(|hold| {
                hold.policy.state == WorkerCatalogState::Waiting
                    && hold.policy.blocked_send_id.as_deref() == Some(refusal.send_id.as_str())
                    && matches!(&refusal.proof, WorkerCatalogProof::Queued { .. })
            });
            let changes_hold = bound.is_some() || current.is_none();
            if bound.is_some_and(|hold| !hold.snapshot_supported())
                || (!delayed_original
                    && changes_hold
                    && !head_catalog::transition_valid(
                        bound.map(|hold| &hold.policy),
                        waiting,
                        refusal,
                        run.as_deref(),
                    ))
                || (earlier_call_unresolved && bound.is_none() && current.is_some())
            {
                return Ok(Ineligible);
            }
            let owner = current
                .as_ref()
                .map_or(&waiting.hold_id, |hold| &hold.policy.hold_id);
            if !head_catalog::settle_refusal(
                &tx,
                attempt_id,
                refusal,
                owner,
                earlier_call_unresolved,
                now,
            )? {
                return Ok(Stale);
            }
            if changes_hold {
                let claimed = earlier_call_unresolved
                    .then(|| (attempt_id.to_owned(), refusal.send_id.clone()));
                let (claimed_attempt_id, claimed_send_id) = claimed.unzip();
                let next = WorkerCatalogHold {
                    task_id: task_id.clone(),
                    session,
                    policy: match bound.filter(|_| delayed_original) {
                        Some(hold) => hold.policy.clone(),
                        None => waiting.clone(),
                    },
                    triggering_attempt_id: bound.map_or(Some(attempt_id.to_owned()), |hold| {
                        hold.triggering_attempt_id.clone()
                    }),
                    claimed_attempt_id,
                    claimed_send_id,
                    created_at_ms: bound.map_or(now, |hold| hold.created_at_ms),
                    updated_at_ms: now,
                };
                // Settling can put back the progress of a refused launch, so
                // read the holds again rather than reuse the earlier copy.
                let Some((Stored::Readable(mut holds), _)) = stored(&tx, &task_id)? else {
                    return Ok(Ineligible);
                };
                holds.pending = Some(next);
                save(&tx, &task_id, &holds, now)?;
            }
            tx.commit_input()?;
            Ok(Applied)
        })
    }

    /// Resolve a bound hold with the receipt of its own send.
    pub fn inbox_worker_catalog_dispose(
        &self,
        expected: &WorkerCatalogHold,
        send_id: &str,
        disposition: &WorkerCatalogDisposition,
        now: i64,
    ) -> Result<WorkerCatalogChange, CoreStoreError> {
        use WorkerCatalogChange::*;
        self.with_inbox_writer("worker_catalog_receipt", |c| {
            let tx = writer_tx(c)?;
            let Some(attempt_id) = &expected.claimed_attempt_id else {
                return Ok(Stale);
            };
            let Some((sent, task_id, _)) = sent_attempt(&tx, attempt_id, send_id)? else {
                return Ok(Stale);
            };
            if pending(&tx, &task_id)?.as_ref() != Some(expected) || !expected.bound_to(&sent) {
                return Ok(Stale);
            }
            let Some((Stored::Readable(mut holds), _)) = stored(&tx, &task_id)? else {
                return Ok(Stale);
            };
            let outcome = match disposition {
                WorkerCatalogDisposition::DeliveredTurn { run_id, episode } => {
                    if episode.state != WorkerCatalogState::Episode
                        || !episode.supported()
                        || episode.hold_id != expected.policy.hold_id
                        || episode.revision <= expected.policy.revision
                        || !head_catalog::record_admission(&tx, attempt_id, None, Some(run_id))?
                    {
                        return Ok(Ineligible);
                    }
                    holds.episode = Some(WorkerCatalogHold {
                        policy: episode.clone(),
                        triggering_attempt_id: Some(attempt_id.clone()),
                        claimed_attempt_id: None,
                        claimed_send_id: None,
                        updated_at_ms: now,
                        ..expected.clone()
                    });
                    ReceiptOutcome::Landed
                }
                WorkerCatalogDisposition::Delivered => ReceiptOutcome::Landed,
                WorkerCatalogDisposition::Unknown | WorkerCatalogDisposition::FinalUnknown => {
                    ReceiptOutcome::Unknown
                }
            };
            holds.pending = None;
            save(&tx, &task_id, &holds, now)?;
            if *disposition == WorkerCatalogDisposition::FinalUnknown {
                attempt::final_unknown_send_tx(&tx, attempt_id, now)?;
            } else {
                attempt::receipt_tx(&tx, attempt_id, &outcome, now, "catalog_receipt")?;
                attempt::stamp_returned_with_outcome(&tx, attempt_id, now);
            }
            tx.commit_input()?;
            Ok(Applied)
        })
    }

    /// Record a trust check the caller applied to its copy of the hold.
    pub fn inbox_worker_catalog_apply_check(
        &self,
        expected: &WorkerCatalogHold,
        next: &WorkerCatalogPolicyRecord,
        now: i64,
    ) -> Result<WorkerCatalogChange, CoreStoreError> {
        use WorkerCatalogChange::*;
        self.with_inbox_writer("worker_catalog_check", |c| {
            let tx = writer_tx(c)?;
            let task_id = &expected.task_id;
            if pending(&tx, task_id)?.as_ref() != Some(expected) {
                return Ok(Stale);
            }
            if expected.policy.state != WorkerCatalogState::Waiting
                || !expected.snapshot_supported()
                || !next.supported()
                || next.hold_id != expected.policy.hold_id
                || next.revision <= expected.policy.revision
                || next.blocked_send_id != expected.policy.blocked_send_id
                || next.blocked_run_id != expected.policy.blocked_run_id
                || !matches!(
                    next.state,
                    WorkerCatalogState::Waiting | WorkerCatalogState::Released
                )
                || !release_eligible(&tx, task_id)?
            {
                return Ok(Ineligible);
            }
            let changed = WorkerCatalogHold {
                policy: next.clone(),
                updated_at_ms: now,
                ..expected.clone()
            };
            if !replace(&tx, task_id, expected, Some(changed), now)? {
                return Ok(Stale);
            }
            tx.commit_input()?;
            Ok(Applied)
        })
    }

    /// Core stopped before this release was used; another claim may take it.
    pub fn inbox_worker_catalog_unbind(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("worker_catalog_unbind", |c| {
            let tx = writer_tx(c)?;
            unbind(&tx, attempt_id, now)?;
            tx.commit_input()
        })
    }

    /// Drop a hold whose own send was refused for another reason. That
    /// refusal's existing handling then decides about the items.
    pub fn inbox_worker_catalog_retire(
        &self,
        expected: &WorkerCatalogHold,
        now: i64,
    ) -> Result<WorkerCatalogChange, CoreStoreError> {
        self.with_inbox_writer("worker_catalog_retire", |c| {
            let tx = writer_tx(c)?;
            if !replace(&tx, &expected.task_id, expected, None, now)? {
                return Ok(WorkerCatalogChange::Stale);
            }
            tx.commit_input()?;
            Ok(WorkerCatalogChange::Applied)
        })
    }

    /// Core stopped before calling the runner. The items return for a later
    /// claim and a released hold is free again. This is not a receipt, and is
    /// refused once anything shows that the call was made.
    pub fn inbox_worker_catalog_defer_unsent(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("worker_catalog_defer_unsent", |c| {
            let tx = writer_tx(c)?;
            let Some(sent) = attempt::get_attempt(&tx, attempt_id)? else {
                return Ok(());
            };
            let InboxTarget::Worker(task_id) = &sent.target else {
                return Ok(());
            };
            if sent.phase != AttemptPhase::Sending || accepted(&tx, &sent)? {
                return Ok(());
            }
            // A launch that was never tried must not bar its items from the next one.
            super::follow_up::keeping_cutoff(&tx, task_id, || {
                attempt::receipt_tx(
                    &tx,
                    attempt_id,
                    &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                    now,
                    "catalog_before_dispatch",
                )
            })?;
            unbind(&tx, attempt_id, now)?;
            attempt::stamp_returned_with_outcome(&tx, attempt_id, now);
            tx.commit_input()?;
            Ok(())
        })
    }
}

fn attempts(
    c: &Connection,
    sql: &str,
    params: [&str; 2],
) -> rusqlite::Result<Vec<WorkerCatalogAttempt>> {
    let ids = c
        .prepare_cached(sql)?
        .query_map(params, |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut found = Vec::with_capacity(ids.len());
    for id in ids {
        let Some(attempt) = attempt::get_attempt(c, &id)? else {
            continue;
        };
        let (refused, held, open) = c.query_row(
            "SELECT catalog_refusal_json IS NOT NULL,catalog_hold_id IS NOT NULL,
                EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i USING(item_id)
                    WHERE m.attempt_id=?1 AND i.attempt_id=?1 AND i.state<>'retired')
             FROM inbox_attempt WHERE attempt_id=?1",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        found.push(WorkerCatalogAttempt {
            attempt,
            refused,
            held,
            open,
        });
    }
    Ok(found)
}

fn accepted(c: &Connection, sent: &InboxAttempt) -> rusqlite::Result<bool> {
    Ok(sent.send_returned_at_ms.is_some()
        || sent.runner_run_id.is_some()
        || head_catalog::submission_id(c, &sent.attempt_id)?.is_some())
}

/// A running worker needs a live residence; an ended one must be able to take a
/// follow-up run. An owner's pause keeps the hold as it is.
fn release_eligible(c: &Connection, task_id: &str) -> rusqlite::Result<bool> {
    if c.query_row(
        "SELECT EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL)",
        [task_id],
        |r| r.get(0),
    )? {
        return Ok(false);
    }
    if claim::residence(c, &target(task_id))?.is_some() {
        return Ok(true);
    }
    Ok(crate::manager::task_record_tx(c, task_id)?.is_some_and(|task| task.can_follow_up()))
}
