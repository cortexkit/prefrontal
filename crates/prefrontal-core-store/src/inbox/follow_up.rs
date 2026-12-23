//! The inbox's follow-up claim: the only claimant for a worker task that has
//! no running turn.
//!
//! A resumable terminal worker with a due `wake` item gets a new run. The
//! claim and the task's move from terminal to running are one transaction:
//! the item claim rides inside the `manager_task` `row_version`
//! compare-and-set, so repeated scheduler passes cannot start two runs, and a
//! lost compare-and-set claims nothing. With no claimable `wake` item the task
//! does not move at all.
//!
//! The compare-and-set clears the task's terminal fields, so the attempt keeps
//! them, together with the row version the claim left. Every way the launch
//! can end without reaching the worker puts them back in the same transaction
//! that ends the attempt: an abandonment (render failure, anchor loss at bytes
//! commit, a stale landing, the 60-second sweep, startup recovery) or a
//! receipt proving the launch send was not delivered. A failed launch also
//! records a durable cutoff, so the same items cannot start another run. A
//! launch the runner refused because its model catalog is withdrawn records no
//! cutoff: the worker's catalog hold delays the next launch of the same items.
//!
//! Unlike the legacy follow-up claim, this one neither retires the prior run's
//! completion notices nor writes a prompt intent: the launch is the attempt's
//! own `session.send`, which the Broca adapter sends and follows.

use cortexkit_role_agent_inbox::{post::Attention, read::ItemState};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use super::{
    attempt, claim, decode, encode, fold, head_catalog, load_item, worker_catalog,
    ActivityObservation, ClaimTrigger, ClaimedInbox, InboxItem, InboxResidence, InboxTarget,
    ReceiptOutcome,
};
use crate::{mint_id, AlfonsoCoreStore, CoreStoreError};

/// The delivery mode a follow-up attempt records: the new run's launch send.
pub const FOLLOW_UP_LAUNCH_MODE: &str = "launch";

/// The only residence a worker's follow-up run is launched on.
const BROCA_HARNESS: &str = "broca";

/// The task fields the follow-up compare-and-set changes, as they were before
/// it. Restoring them undoes a claim whose run never started.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FollowUpPriorTerminal {
    pub task_state: Option<String>,
    pub status_snapshot: String,
    pub recovery_state: String,
    pub completed_at: Option<i64>,
    pub terminal_reason: Option<String>,
    pub last_error: Option<String>,
    pub retain_until: Option<i64>,
    pub memory_evicted_at: Option<i64>,
    pub started_at: Option<i64>,
    pub progress_json: Option<String>,
}

impl FollowUpPriorTerminal {
    pub fn of(task: &ManagerTaskRecord) -> Self {
        Self {
            task_state: task.task_state.clone(),
            status_snapshot: task.status_snapshot.clone(),
            recovery_state: task.recovery_state.clone(),
            completed_at: task.completed_at,
            terminal_reason: task.terminal_reason.clone(),
            last_error: task.last_error.clone(),
            retain_until: task.retain_until,
            memory_evicted_at: task.memory_evicted_at,
            started_at: task.started_at,
            progress_json: task.progress_json.clone(),
        }
    }
}

/// Recorded when a follow-up launch fails: the store-wide insert-sequence
/// high-water mark and the failure time. Only an item inserted after the
/// failure, or one whose `deliver_after_ms` falls after it and is now due,
/// may start another follow-up run. It survives restart, so a launch that
/// keeps failing cannot loop on the same items.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FollowUpCutoff {
    pub insert_seq: i64,
    pub failed_at_ms: i64,
}

impl FollowUpCutoff {
    /// Whether `item` may start a follow-up run at `now_ms` under this cutoff.
    pub fn admits(&self, item: &InboxItem, now_ms: i64) -> bool {
        let due_at = item.notice.deliver_after_ms.unwrap_or(0);
        item.insert_seq > self.insert_seq
            || (i128::from(due_at) > i128::from(self.failed_at_ms)
                && i128::from(due_at) <= i128::from(now_ms))
    }
}

/// A worker task the follow-up claimant may revive: resumable, terminal and
/// holding pending items.
#[derive(Clone, Debug, PartialEq)]
pub struct FollowUpTarget {
    pub task_id: String,
    /// The terminal row version the claim's compare-and-set expects.
    pub row_version: i64,
    /// The task's live worker scope before the claim, if it still has one.
    /// The claim refuses when it no longer matches.
    pub residence: Option<InboxResidence>,
    pub cutoff: Option<FollowUpCutoff>,
}

#[derive(Clone, Debug)]
pub struct FollowUpClaim {
    pub task_id: String,
    pub expected_row_version: i64,
    /// The epoch of [`FollowUpTarget::residence`], or `None` when the task
    /// had no live scope.
    pub expected_residence_epoch: Option<i64>,
    /// Policy-ready candidates, as for any claim.
    pub candidate_ids: Vec<String>,
    /// Candidates that may join the run but not start it: wake items the
    /// wake policy holds back, and wake items a failed launch's cutoff excludes.
    pub ride_only_ids: Vec<String>,
    pub observation: ActivityObservation,
    pub now_ms: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum FollowUpReply {
    Claimed(ClaimedInbox),
    /// The compare-and-set lost: another claimant moved the task first.
    Lost,
    /// No candidate can start the run; the task was not touched.
    NothingClaimable,
    EpochMismatch,
    /// The task cannot be revived here: it is no longer resumable, or its
    /// session is not bound to a Broca residence.
    Unavailable,
}

/// What a non-resumable terminal transition left of the worker's inbox:
/// items retired undelivered, and items whose delivery was still unresolved.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TargetTerminalCounts {
    pub retired: i64,
    pub in_flight: i64,
    pub unconfirmed: i64,
}

impl TargetTerminalCounts {
    /// The line the worker's completion notice carries. Zero counts are left
    /// out; the caller adds the line only when some item was affected.
    pub fn notice_line(&self, task_id: &str) -> String {
        let counts = [
            (self.retired, "never delivered"),
            (self.in_flight, "still being sent"),
            (self.unconfirmed, "with delivery unknown"),
        ]
        .into_iter()
        .filter(|(count, _)| *count > 0)
        .map(|(count, state)| format!("{count} {state}"))
        .collect::<Vec<_>>()
        .join(", ");
        format!("Messages for worker {task_id} when it ended: {counts}.")
    }
}

/// The worker scope a follow-up may launch into, whatever the task's state.
fn scope_residence(
    c: &Connection,
    task: &ManagerTaskRecord,
) -> rusqlite::Result<Option<InboxResidence>> {
    let Some(session) = task.session_id.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    c.query_row(
        "SELECT scope_epoch,CASE WHEN worker_runner IS NOT NULL THEN 'broca' ELSE harness END,
          CASE WHEN worker_runner IS NOT NULL AND worker_runner <> 'broca' THEN json_object('session',bound_session,'scope_ref',scope_ref,'runner_module',worker_runner,'harness',harness)
            ELSE json_object('session',bound_session,'scope_ref',scope_ref) END
         FROM session_scope WHERE task_id=?1 AND kind='worker' AND bound_session=?2 AND removed_at IS NULL",
        params![task.background_task_id, session],
        |r| {
            Ok(InboxResidence {
                epoch: r.get(0)?,
                harness: r.get(1)?,
                address: decode(r.get(2)?)?,
            })
        },
    )
    .optional()
}

fn cutoff(c: &Connection, task_id: &str) -> rusqlite::Result<Option<FollowUpCutoff>> {
    c.query_row(
        "SELECT insert_seq,failed_at_ms FROM inbox_follow_up_cutoff WHERE task_id=?1",
        [task_id],
        |r| {
            Ok(FollowUpCutoff {
                insert_seq: r.get(0)?,
                failed_at_ms: r.get(1)?,
            })
        },
    )
    .optional()
}

/// The stored pre-claim fields and post-claim row version of a follow-up
/// attempt, or `None` for any other attempt.
fn claimed_task(
    c: &Connection,
    attempt_id: &str,
) -> rusqlite::Result<Option<(String, FollowUpPriorTerminal, i64)>> {
    let row = c
        .query_row(
            "SELECT target_id,prior_task_json,task_row_version FROM inbox_attempt
             WHERE attempt_id=?1 AND trigger='follow_up' AND target_kind='worker'",
            [attempt_id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((task_id, Some(prior), Some(row_version))) = row else {
        return Ok(None);
    };
    Ok(Some((task_id, decode(prior)?, row_version)))
}

/// Put the task back where the claim found it. Logged when the task has
/// moved on, because then it is left alone.
fn roll_back(tx: &Transaction<'_>, attempt_id: &str, now: i64) -> rusqlite::Result<()> {
    let Some((task_id, prior, row_version)) = claimed_task(tx, attempt_id)? else {
        return Ok(());
    };
    let restored = worker_catalog::keep_across_restore(tx, &task_id, now, || {
        crate::manager::restore_follow_up_tx(tx, &task_id, row_version, &prior, now)
    })?;
    if !restored {
        tracing::warn!(
            attempt_id,
            task_id,
            "inbox follow-up ended without a run, but the task moved on; it is left as it is"
        );
    }
    Ok(())
}

/// Run `f`, which may record a cutoff, and put the previous cutoff back.
pub(super) fn keeping_cutoff<T>(
    tx: &Transaction<'_>,
    task_id: &str,
    f: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let before = cutoff(tx, task_id)?;
    let result = f()?;
    if cutoff(tx, task_id)? != before {
        write_cutoff(tx, task_id, before)?;
    }
    Ok(result)
}

fn write_cutoff(
    tx: &Transaction<'_>,
    task_id: &str,
    cutoff: Option<FollowUpCutoff>,
) -> rusqlite::Result<()> {
    let Some(cutoff) = cutoff else {
        tx.execute(
            "DELETE FROM inbox_follow_up_cutoff WHERE task_id=?1",
            [task_id],
        )?;
        return Ok(());
    };
    tx.execute(
        "INSERT INTO inbox_follow_up_cutoff(task_id,insert_seq,failed_at_ms) VALUES(?1,?2,?3)
         ON CONFLICT(task_id) DO UPDATE SET insert_seq=excluded.insert_seq,failed_at_ms=excluded.failed_at_ms",
        params![task_id, cutoff.insert_seq, cutoff.failed_at_ms],
    )?;
    Ok(())
}

fn record_cutoff(tx: &Transaction<'_>, attempt_id: &str, now: i64) -> rusqlite::Result<()> {
    let Some((task_id, _, _)) = claimed_task(tx, attempt_id)? else {
        return Ok(());
    };
    let mark: i64 = tx.query_row(
        "SELECT COALESCE(MAX(insert_seq),0) FROM inbox_item",
        [],
        |r| r.get(0),
    )?;
    write_cutoff(
        tx,
        &task_id,
        Some(FollowUpCutoff {
            insert_seq: mark,
            failed_at_ms: now,
        }),
    )
}

/// Called by the store's abandonment, inside its transaction, after the
/// attempt moved to `abandoned`. A follow-up attempt's run never started, so
/// its task returns to the stored terminal fields.
pub(super) fn on_abandoned(
    tx: &Transaction<'_>,
    attempt_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    roll_back(tx, attempt_id, now)
}

/// Called by the store's receipt transaction before it settles the attempt.
/// A not-delivered receipt for a follow-up launch send that was in `sending`
/// rolls the task back and records the failed-launch cutoff, unless the refusal
/// was a catalog withdrawal; a landed launch clears an earlier cutoff. An
/// unknown outcome changes nothing: the task stays running and the worker's run
/// state resolves it.
pub(super) fn on_receipt(
    tx: &Transaction<'_>,
    attempt: &attempt::ReceiptAttempt,
    outcome: &ReceiptOutcome,
    now: i64,
) -> rusqlite::Result<()> {
    if attempt.trigger != ClaimTrigger::FollowUp {
        return Ok(());
    }
    // Only the first receipt for the send acts; it settles the attempt.
    let sending: bool = tx.query_row(
        "SELECT phase='sending' FROM inbox_attempt WHERE attempt_id=?1",
        [&attempt.attempt_id],
        |r| r.get(0),
    )?;
    if !sending {
        return Ok(());
    }
    match outcome {
        ReceiptOutcome::Unsent(_) => {
            roll_back(tx, &attempt.attempt_id, now)?;
            if !head_catalog::proven_refused(tx, &attempt.attempt_id)? {
                record_cutoff(tx, &attempt.attempt_id, now)?;
            }
        }
        ReceiptOutcome::Landed => {
            if let InboxTarget::Worker(task_id) = &attempt.target {
                write_cutoff(tx, task_id, None)?;
            }
        }
        ReceiptOutcome::Unknown => {}
    }
    Ok(())
}

/// The target-terminal event for a worker task, in the caller's transaction.
/// When the task can no longer resume, its pending items retire as
/// `target_terminal`, and the counts are returned for the completion notice.
/// `None` when the task can still resume or nothing was addressed to it.
pub(crate) fn apply_target_terminal_tx(
    c: &Transaction<'_>,
    task_id: &str,
    now: i64,
) -> rusqlite::Result<Option<TargetTerminalCounts>> {
    let target = InboxTarget::Worker(task_id.to_owned());
    if !claim::target_terminal(c, &target)? {
        return Ok(None);
    }
    let ids = c
        .prepare(
            "SELECT item_id FROM inbox_item INDEXED BY inbox_item_due
             WHERE target_kind='worker' AND target_id=?1 AND state='pending' ORDER BY insert_seq",
        )?
        .query_map([task_id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut retired = 0;
    for id in &ids {
        if let Some(item) = load_item(c, id)? {
            if item.family == crate::awaited_work::delivery::AWAITED_WORK_RESULT
                && !crate::awaited_work::delivery::worker_ended(c, task_id)?
            {
                continue;
            }
            attempt::retire(c, &item, "target_terminal", now)?;
            retired += 1;
        }
    }
    let count = |state: &str| -> rusqlite::Result<i64> {
        c.query_row(
            "SELECT count(*) FROM inbox_item INDEXED BY inbox_item_due
             WHERE target_kind='worker' AND target_id=?1 AND state=?2",
            params![task_id, state],
            |r| r.get(0),
        )
    };
    let counts = TargetTerminalCounts {
        retired,
        in_flight: count("in_flight")?,
        unconfirmed: count("unconfirmed")?,
    };
    if counts == TargetTerminalCounts::default() {
        return Ok(None);
    }
    tracing::info!(
        task_id,
        ?counts,
        "worker inbox closed by a non-resumable terminal transition"
    );
    Ok(Some(counts))
}

impl AlfonsoCoreStore {
    /// Worker tasks that hold pending items and could resume: candidates for
    /// a follow-up run.
    pub fn inbox_follow_up_targets(&self) -> Result<Vec<FollowUpTarget>, CoreStoreError> {
        let workers = self
            .inbox_scheduler_targets()?
            .into_iter()
            .filter_map(|target| match target {
                InboxTarget::Worker(task_id) => Some(task_id),
                InboxTarget::Head(_) => None,
            })
            .collect::<Vec<_>>();
        self.with_read(|c| {
            let mut targets = Vec::new();
            for task_id in workers {
                let Some(task) = crate::manager::task_record_tx(c, &task_id)? else {
                    continue;
                };
                if !task.can_follow_up() {
                    continue;
                }
                targets.push(FollowUpTarget {
                    residence: scope_residence(c, &task)?,
                    cutoff: cutoff(c, &task_id)?,
                    row_version: task.row_version,
                    task_id,
                });
            }
            Ok(targets)
        })
    }

    /// The failed-launch cutoff recorded for `task_id`, if any.
    pub fn inbox_follow_up_cutoff(
        &self,
        task_id: &str,
    ) -> Result<Option<FollowUpCutoff>, CoreStoreError> {
        self.with_read(|c| cutoff(c, task_id))
    }

    /// What a follow-up attempt stored at claim: the task's terminal fields
    /// before the claim and the row version after it.
    pub fn inbox_follow_up_claimed_task(
        &self,
        attempt_id: &str,
    ) -> Result<Option<(FollowUpPriorTerminal, i64)>, CoreStoreError> {
        self.with_read(|c| {
            Ok(claimed_task(c, attempt_id)?.map(|(_, prior, row_version)| (prior, row_version)))
        })
    }

    /// The follow-up claim. In one transaction: revalidate the candidates as
    /// any claim does, require a `wake` anchor that the cutoff admits, move the
    /// task from terminal to running by its row-version compare-and-set, and
    /// claim the items for the new run under the task's bound Broca session.
    /// Without an anchor only the candidates' own retirements (expired,
    /// obsolete) commit and the task is untouched; a lost compare-and-set or a
    /// non-Broca residence commits nothing.
    pub fn inbox_follow_up_claim(
        &self,
        request: &FollowUpClaim,
    ) -> Result<FollowUpReply, CoreStoreError> {
        self.follow_up_claim(request, false)
    }

    /// The same claim for a caller that checks catalog trust. A worker with a
    /// released catalog hold gives it to this launch; without that caller the
    /// hold keeps blocking.
    pub fn inbox_follow_up_claim_with_catalog(
        &self,
        request: &FollowUpClaim,
    ) -> Result<FollowUpReply, CoreStoreError> {
        self.follow_up_claim(request, true)
    }

    fn follow_up_claim(
        &self,
        request: &FollowUpClaim,
        catalog_enabled: bool,
    ) -> Result<FollowUpReply, CoreStoreError> {
        self.with_inbox_writer("follow_up_claim", |c| {
            let tx = crate::board_generations::transaction(c)?;
            let target = InboxTarget::Worker(request.task_id.clone());
            let Some(task) = crate::manager::task_record_tx(&tx, &request.task_id)? else {
                return Ok(FollowUpReply::Unavailable);
            };
            if !task.can_follow_up() {
                return Ok(FollowUpReply::Unavailable);
            }
            let before = scope_residence(&tx, &task)?;
            if before.as_ref().map(|r| r.epoch) != request.expected_residence_epoch {
                return Ok(FollowUpReply::EpochMismatch);
            }
            if before.as_ref().is_some_and(|r| r.harness != BROCA_HARNESS) {
                return Ok(FollowUpReply::Unavailable);
            }
            let limit = cutoff(&tx, &request.task_id)?;
            let epoch = before.as_ref().map_or(0, |r| r.epoch);
            let mut items = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for id in &request.candidate_ids {
                if !seen.insert(id) {
                    continue;
                }
                let Some(item) = load_item(&tx, id)? else { continue };
                if item.target != target || item.state != ItemState::Pending {
                    continue;
                }
                // Awaited work waits for the owner's revival and must not
                // start or join the send that revives a terminal worker.
                if item.family == crate::awaited_work::delivery::AWAITED_WORK_RESULT {
                    continue;
                }
                if item
                    .notice
                    .expires_at_ms
                    .is_some_and(|at| i128::from(at) <= i128::from(request.now_ms))
                {
                    attempt::retire(&tx, &item, "expired", request.now_ms)?;
                    continue;
                }
                if i128::from(item.notice.deliver_after_ms.unwrap_or(0)) > i128::from(request.now_ms) {
                    continue;
                }
                if !claim::current(&tx, &item)? {
                    attempt::retire(&tx, &item, "obsolete", request.now_ms)?;
                    continue;
                }
                if let Some(reason) = fold::settled_reason(&tx, &item)? {
                    attempt::retire(&tx, &item, reason, request.now_ms)?;
                    continue;
                }
                // Retire notices that cannot start another run, even if the
                // scheduler has not swept them yet.
                if claim::terminal_for_item(&tx, &item)? {
                    attempt::retire(&tx, &item, "target_terminal", request.now_ms)?;
                    continue;
                }
                if claim::blocked(&tx, id, epoch, &request.observation, request.now_ms)? {
                    continue;
                }
                if !fold::has_free(&tx, &item)? {
                    continue;
                }
                items.push(item);
            }
            items.sort_by_key(|item| {
                (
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
            let anchored = ordered.iter().any(|item| {
                attempt::anchor(item, ClaimTrigger::FollowUp, false, &request.ride_only_ids)
                    && limit.is_none_or(|limit| limit.admits(item, request.now_ms))
            });
            // Read the hold after the retirements above: they can end it.
            let hold = worker_catalog::admission(&tx, &target, catalog_enabled)?;
            if !anchored || hold.blocks() {
                worker_catalog::prune(&tx, &target, request.now_ms)?;
                tx.commit()?;
                return Ok(FollowUpReply::NothingClaimable);
            }
            let prior = FollowUpPriorTerminal::of(&task);
            if !crate::manager::follow_up_cas_tx(&tx, &request.task_id, request.expected_row_version, request.now_ms)? {
                return Ok(FollowUpReply::Lost);
            }
            // A worker the circuit breaker cancelled comes back under the same
            // scope ref at the next epoch, in this commit.
            crate::session_scope::refresh_task_scope_tx(&tx, &request.task_id, request.now_ms)?;
            let Some((epoch, harness, address)) = claim::residence(&tx, &target)? else {
                return Ok(FollowUpReply::Unavailable);
            };
            if harness != BROCA_HARNESS {
                return Ok(FollowUpReply::Unavailable);
            }
            let row_version: i64 = tx.query_row(
                "SELECT row_version FROM manager_task WHERE background_task_id=?1",
                [&request.task_id],
                |r| r.get(0),
            )?;
            let id = format!("inbox-{}", mint_id(&tx, "attempt")?);
            let send = mint_id(&tx, "inbox-send")?;
            tx.execute(
                "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                 residence_epoch,delivery_mode,phase,prior_task_json,task_row_version,created_at_ms)
                 VALUES(?1,?2,'worker',?3,'follow_up',?4,?5,?6,?7,'claimed',?8,?9,?10)",
                params![
                    id,
                    send,
                    request.task_id,
                    harness,
                    encode(&address)?,
                    epoch,
                    FOLLOW_UP_LAUNCH_MODE,
                    encode(&prior)?,
                    row_version,
                    request.now_ms
                ],
            )?;
            if !hold.bind(&tx, &id, &send, request.now_ms)? {
                return Ok(FollowUpReply::Lost);
            }
            let mut folds = Vec::new();
            let mut claimed = Vec::new();
            for (ordinal, item) in ordered.iter().enumerate() {
                let changed = tx.execute(
                    "UPDATE inbox_item SET state='in_flight',attempt_id=?2 WHERE item_id=?1 AND state='pending'",
                    params![item.item_id, id],
                )?;
                if changed == 0 {
                    continue;
                }
                let snapshot = fold::reserve(&tx, item, &id)?;
                tx.execute(
                    "INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,fold_snapshot_json) VALUES(?1,?2,?3,?4)",
                    params![id, item.item_id, ordinal as i64, snapshot.as_ref().map(encode).transpose()?],
                )?;
                folds.extend(snapshot);
                claimed.push(load_item(&tx, &item.item_id)?.expect("claimed item exists"));
            }
            let attempt = attempt::get_attempt(&tx, &id)?.expect("created attempt exists");
            tx.commit()?;
            Ok(FollowUpReply::Claimed(ClaimedInbox {
                attempt,
                items: claimed,
                folds,
                force_plain_runner_queue: false,
                required_account_continuation: None,
                checked_account_wait: None,
            }))
        })
    }

    /// A follow-up launch failed before its wire send: abandon the attempt,
    /// returning its items to `pending` and the task to its terminal fields,
    /// and record the failed-launch cutoff, in one transaction. Returns
    /// whether the attempt was still `claimed` or `ready`.
    pub fn inbox_follow_up_launch_failed(
        &self,
        attempt_id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("follow_up_launch_failed", |c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            let abandoned = attempt::abandon(&tx, attempt_id, now)?;
            if abandoned {
                record_cutoff(&tx, attempt_id, now)?;
            }
            tx.commit_input()?;
            Ok(abandoned)
        })
    }
}
