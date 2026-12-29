//! A bounded end for `unconfirmed` items.
//!
//! An item is `unconfirmed` when its delivery may already be in the target's
//! custody: a receipt proved nothing, or a legacy notice was adopted while its
//! intent was still unsettled. The owner of that delivery keeps retrying it under
//! the same delivery key (the effect path redrives the same `effect_id`, and the
//! host plugin's dedup ledger returns the stored outcome or probes the session
//! transcript for it; Broca answers `send.status` for the same `send_id`), so a
//! late confirmation still lands the item and the target never gets it twice.
//!
//! Before this pass, only a `completed` intent ever moved an `unconfirmed` item.
//! When the owner's own retry ended without proving delivery (the effect path's
//! bounded reconcile ending `undelivered_reconcile_exhausted`, a retention prune
//! leaving only a tombstone, a Pi redrive that never lands, or a Broca follow lost
//! with the process), nothing ever looked at the item again and it stayed
//! `unconfirmed` forever.
//!
//! [`AlfonsoCoreStore::inbox_reconcile_unconfirmed`] runs on every scheduler pass
//! and gives each `unconfirmed` item one of three ends:
//!
//! - **landed** when the owner's record proves delivery: a `completed` intent,
//!   or the tombstone a pruned `completed` intent left;
//! - **pending** again when the record proves the notice was never presented (a
//!   clean host refusal, a not-sent, the tombstone of one), so the next claim
//!   delivers it once under a new attempt;
//! - **retired `undeliverable`** once it has stayed unproven for
//!   [`UNCONFIRMED_BOUND_MS`]. Nobody proved the target saw it, so it is not
//!   recorded as delivered; the retirement writes one error line naming the
//!   target, family and delivery key, and an `inbox_alarm` row.
//!
//! A finished worker's item is left to the stranded sweep, which retires it as
//! `target_terminal` first.

use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::attempt::{self, get_attempt, ReceiptOutcome, ReturnCause};
use super::head_status::{head_verdict, intent_row, HeadVerdict};
use super::{claim, load_item, InboxItem, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// How long an item may stay `unconfirmed` with nothing proving its delivery
/// either way. Measured from when it became `unconfirmed`: its attempt's
/// settlement (the receipt that left no member in flight), or, for an adopted
/// legacy notice, the adoption. It is well past the effect path's own bounded
/// reconcile and a Broca follow's polling, so a delivery still being retried
/// under its own key has its answer first.
pub const UNCONFIRMED_BOUND_MS: i64 = 60 * 60_000;

/// One settled Broca send that left a worker's late awaited result `unconfirmed`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnconfirmedWorkerResultSend {
    pub attempt_id: String,
    pub send_id: String,
    /// The worker session the send was addressed to, as its attempt recorded it.
    pub session: Option<String>,
    /// When the send started, or when its attempt was created if it never did.
    pub sent_at_ms: i64,
}

/// What one [`AlfonsoCoreStore::inbox_reconcile_unconfirmed`] changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnconfirmedReconcile {
    pub landed: usize,
    /// Returned to `pending`: the record proved the notice was never presented.
    pub returned: usize,
    pub undeliverable: usize,
}

impl UnconfirmedReconcile {
    pub fn total(&self) -> usize {
        self.landed + self.returned + self.undeliverable
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Land,
    Return,
    Undeliverable,
}

/// The status a retention prune left for `effect_id`, when the intent row is gone.
fn tombstone(c: &Connection, effect_id: &str) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT status FROM effect_intent_tombstone WHERE effect_id=?1",
        [effect_id],
        |r| r.get(0),
    )
    .optional()
}

/// A pruned intent always settled first: `completed` was delivered, every other
/// settled status that may be pruned (`terminal`, `not_sent`, `superseded`)
/// never presented the notice. A wake that settled undelivered is never pruned.
fn tombstone_end(status: &str) -> End {
    if status == "completed" {
        End::Land
    } else {
        End::Return
    }
}

/// The delivery key a log line names, and when the item became `unconfirmed`.
fn key_and_since(c: &Connection, item: &InboxItem) -> rusqlite::Result<(String, i64)> {
    if let Some(attempt_id) = &item.attempt_id {
        let row = c
            .query_row(
                "SELECT send_id,COALESCE(settled_at_ms,last_report_ms,sending_at_ms,created_at_ms)
                 FROM inbox_attempt WHERE attempt_id=?1",
                [attempt_id],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()?;
        if let Some((send_id, since)) = row {
            // A head attempt's intent carries the attempt id as its effect id; a
            // Broca send is identified by its send id.
            let key = match item.target {
                InboxTarget::Head(_) => format!("effect_id={attempt_id}"),
                InboxTarget::Worker(_) => format!("send_id={send_id}"),
            };
            return Ok((key, since));
        }
    }
    let key = match &item.legacy_effect_id {
        Some(effect) => format!("effect_id={effect}"),
        None => format!("item_id={}", item.item_id),
    };
    Ok((key, item.created_at_ms))
}

/// What the owner's record proves about `item`, or `None` when it proves
/// nothing yet.
fn proven(c: &Connection, item: &InboxItem) -> rusqlite::Result<Option<End>> {
    if let Some(attempt_id) = &item.attempt_id {
        let Some(attempt) = get_attempt(c, attempt_id)? else {
            return Ok(None);
        };
        // A Broca worker's proof comes only from Broca, which its adapter asks
        // by the same send id; the store has nothing to read.
        if !matches!(attempt.target, InboxTarget::Head(_)) {
            return Ok(None);
        }
        return Ok(match intent_row(c, attempt_id)? {
            Some(row) => match head_verdict(&attempt.adapter, Some(&row)) {
                HeadVerdict::Landed => Some(End::Land),
                HeadVerdict::Unsent(_) | HeadVerdict::ReasonlessRefusal => Some(End::Return),
                HeadVerdict::Undeliverable => Some(End::Undeliverable),
                HeadVerdict::InFlight | HeadVerdict::Unconfirmed => None,
            },
            // The receipt that made the item `unconfirmed` came from whatever
            // sent it, so a missing intent proves nothing unless a prune left
            // its tombstone.
            None => tombstone(c, attempt_id)?.map(|status| tombstone_end(&status)),
        });
    }
    // An adopted legacy notice with its intent row still present is settled by
    // the adoption reconcile from that row. Only a pruned row is read here; the
    // ask families judge their own several intents there as well.
    let Some(effect) = &item.legacy_effect_id else {
        return Ok(None);
    };
    if super::adopt_b::GROUP_B_FAMILIES.contains(&item.family.as_str()) {
        return Ok(None);
    }
    let live: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1)",
        [effect],
        |r| r.get(0),
    )?;
    if live {
        return Ok(None);
    }
    Ok(tombstone(c, effect)?.map(|status| tombstone_end(&status)))
}

fn decide(c: &Connection, item: &InboxItem, now: i64) -> rusqlite::Result<Option<End>> {
    if item.state != ItemState::Unconfirmed {
        return Ok(None);
    }
    if matches!(item.target, InboxTarget::Worker(_))
        && claim::terminal_for(c, &item.target, &item.family)?
    {
        return Ok(None);
    }
    if let Some(end) = proven(c, item)? {
        return Ok(Some(end));
    }
    let (_, since) = key_and_since(c, item)?;
    Ok((now.saturating_sub(since) >= UNCONFIRMED_BOUND_MS).then_some(End::Undeliverable))
}

/// `unconfirmed` items `decide` may end now. A worker attempt's delivery proof
/// is held by Broca, never by the store, so such an item can only end at the
/// bound; younger ones are not loaded on every pass.
fn candidates(store: &AlfonsoCoreStore, c: &Connection, now: i64) -> rusqlite::Result<Vec<String>> {
    store.read_undelivered_inbox(
        "SELECT i.item_id FROM inbox_item i INDEXED BY inbox_item_undelivered_state_idx
          LEFT JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
          WHERE i.state IN ('pending','in_flight','unconfirmed')
             AND i.state='unconfirmed' AND i.created_at_ms <= ?1
             AND COALESCE(a.adapter,'')!='runner'
             AND NOT (COALESCE(a.adapter,'')='broca' AND i.target_kind='worker' AND i.family='awaited_work_result')
            AND (i.target_kind!='worker' OR i.attempt_id IS NULL
              OR COALESCE(a.settled_at_ms,a.last_report_ms,a.sending_at_ms,a.created_at_ms,i.created_at_ms) <= ?2)
          ORDER BY i.created_at_ms, i.insert_seq",
        |sql| c.prepare(sql)?
            .query_map(params![now, now.saturating_sub(UNCONFIRMED_BOUND_MS)], |r| r.get(0))?
            .collect(),
    )
}

fn due(store: &AlfonsoCoreStore, c: &Connection, now: i64) -> rusqlite::Result<Vec<String>> {
    let mut due = Vec::new();
    for id in candidates(store, c, now)? {
        if let Some(item) = load_item(c, &id)? {
            if decide(c, &item, now)?.is_some() {
                due.push(id);
            }
        }
    }
    Ok(due)
}

fn land(tx: &Transaction<'_>, item: &InboxItem, now: i64) -> rusqlite::Result<()> {
    if let Some(attempt_id) = &item.attempt_id {
        // The receipt lands every member the attempt still owns, as a late
        // `completed` read by the head mapping would.
        let at = tx
            .query_row(
                "SELECT settled_at FROM effect_intent WHERE effect_id=?1",
                [attempt_id],
                |r| r.get::<_, Option<i64>>(0),
            )
            .optional()?
            .flatten()
            .unwrap_or(now);
        attempt::receipt_tx(
            tx,
            attempt_id,
            &ReceiptOutcome::Landed,
            at,
            "unconfirmed_landing",
        )?;
        return Ok(());
    }
    tx.execute(
        "UPDATE inbox_item SET state='landed', landing_kind='body', notice_state='named',
         notice_attempt_id=NULL, terminal_at_ms=?2 WHERE item_id=?1 AND state='unconfirmed'",
        params![item.item_id, now],
    )?;
    super::adopt_b::settle_landed_conn(tx, &item.item_id, now)?;
    super::adopt_c::settle_landed_conn(tx, &item.item_id, now)?;
    Ok(())
}

fn reconcile_tx(
    tx: &Transaction<'_>,
    id: &str,
    now: i64,
) -> rusqlite::Result<UnconfirmedReconcile> {
    let mut report = UnconfirmedReconcile::default();
    {
        // Judged again from the current row: an earlier member's receipt may
        // already have landed this one.
        let Some(item) = load_item(tx, id)? else {
            return Ok(report);
        };
        let Some(end) = decide(tx, &item, now)? else {
            return Ok(report);
        };
        match end {
            End::Land => {
                land(tx, &item, now)?;
                report.landed += 1;
            }
            End::Return => {
                attempt::unsent(tx, &item, &ReturnCause::Unblocked, now)?;
                report.returned += 1;
            }
            End::Undeliverable => {
                let (key, since) = key_and_since(tx, &item)?;
                let (kind, target) = super::target_parts(&item.target);
                tracing::error!(
                    item_id = %item.item_id,
                    target_kind = kind,
                    target,
                    family = %item.family,
                    delivery_key = %key,
                    unconfirmed_since_ms = since,
                    "inbox item retired undeliverable: its delivery stayed unconfirmed past the bound"
                );
                attempt::retire_quietly(tx, &item, "undeliverable", now)?;
                report.undeliverable += 1;
            }
        }
    }
    Ok(report)
}

pub(crate) const EXPIRED_RUNNER_RECEIPT_IDS_SQL: &str = "SELECT DISTINCT a.attempt_id
    FROM inbox_item i INDEXED BY inbox_item_undelivered_state_idx
    JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
    WHERE i.state IN ('pending','in_flight','unconfirmed') AND i.state='unconfirmed'
    AND i.target_kind='head' AND a.adapter=?1
    AND COALESCE(a.settled_at_ms,a.last_report_ms,a.sending_at_ms,a.created_at_ms)<=?2";

impl AlfonsoCoreStore {
    /// Resume Broca receipt checks for worker notices after a restart.
    pub fn inbox_unconfirmed_worker_notice_attempts(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(
                "SELECT DISTINCT a.attempt_id
                 FROM inbox_item i INDEXED BY inbox_item_undelivered_created_idx
                  JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
                  WHERE i.state IN ('pending','in_flight','unconfirmed') AND i.state='unconfirmed'
                    AND i.target_kind='worker'
                     AND a.adapter='broca' AND a.phase='settled'
                     AND NOT EXISTS(SELECT 1 FROM inbox_target_refusal r
                         WHERE r.item_id=i.item_id AND r.code='outcome_unknown')",
            )?
            .query_map([], |r| r.get(0))?
            .collect()
        })
    }

    pub fn inbox_has_unconfirmed_worker_notice(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i USING(item_id)
                   WHERE m.attempt_id=?1 AND i.attempt_id=?1 AND i.state='unconfirmed'
                      AND i.target_kind='worker')",
                [id],
                |r| r.get(0),
            )
        })
    }

    /// The settled Broca sends that left a worker's late awaited results
    /// `unconfirmed`, where each result is still waiting to be delivered. Broca
    /// answered without proving delivery, so only other evidence, such as the
    /// worker's transcript, can settle them before the bound.
    pub fn inbox_unconfirmed_worker_result_sends(
        &self,
        task_id: &str,
    ) -> Result<Vec<UnconfirmedWorkerResultSend>, CoreStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare_cached(
                "SELECT DISTINCT a.attempt_id,a.send_id,a.address_json,
                        COALESCE(a.sending_at_ms,a.created_at_ms)
                 FROM inbox_item i JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
                 WHERE i.target_kind='worker' AND i.target_id=?1 AND i.state='unconfirmed'
                   AND i.family='awaited_work_result'
                   AND json_extract(i.source_json,'$.progress_seq') IS NULL
                   AND a.adapter='broca' AND a.phase='settled'
                   AND EXISTS (SELECT 1 FROM awaited_work w WHERE w.notice_inbox_id=i.item_id
                       AND w.owner_kind='worker' AND w.owner_id=?1
                       AND w.state IN ('done','failed','lost') AND w.delivered_at_ms IS NULL
                       AND w.result_dropped_at_ms IS NULL)
                 ORDER BY 4, a.attempt_id",
            )?;
            let rows = stmt.query_map([task_id], |r| {
                let address: Option<String> = r.get(2)?;
                Ok(UnconfirmedWorkerResultSend {
                    attempt_id: r.get(0)?,
                    send_id: r.get(1)?,
                    session: address
                        .and_then(|address| serde_json::from_str(&address).ok())
                        .and_then(|address| crate::address_value_session(&address)),
                    sent_at_ms: r.get(3)?,
                })
            })?;
            rows.collect()
        })
    }

    /// Find results due for Broca's last receipt check.
    pub fn inbox_expired_worker_result_attempts(
        &self,
        now: i64,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            self.read_undelivered_inbox(
                "SELECT DISTINCT a.attempt_id FROM inbox_item i INDEXED BY inbox_item_undelivered_state_idx
                 JOIN inbox_attempt a USING(attempt_id)
                 WHERE i.state IN ('pending','in_flight','unconfirmed') AND i.state='unconfirmed'
                   AND i.target_kind='worker' AND i.family='awaited_work_result'
                   AND a.adapter='broca' AND a.phase='settled'
                   AND COALESCE(a.settled_at_ms,a.last_report_ms,a.sending_at_ms,a.created_at_ms)<=?1",
                |sql| c.prepare_cached(sql)?.query_map([now.saturating_sub(UNCONFIRMED_BOUND_MS)], |r| r.get(0))?.collect(),
            )
        })
    }

    /// End results that are still unconfirmed after Broca's last receipt check.
    pub fn inbox_retire_expired_worker_results(
        &self,
        id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("expired_worker_receipt", |c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let items = tx.prepare(
                "SELECT i.item_id FROM inbox_item i JOIN inbox_attempt a USING(attempt_id)
                 WHERE a.attempt_id=?1 AND a.adapter='broca' AND a.phase='settled'
                   AND i.target_kind='worker' AND i.family='awaited_work_result' AND i.state='unconfirmed'",
            )?.query_map([id], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for item in items {
                reconcile_tx(&tx, &item, now)?;
            }
            tx.commit_input()?;
            Ok(())
        })
    }

    /// Discover expired runner receipts without holding a writer across the probe.
    pub fn inbox_expired_runner_receipts(
        &self,
        now: i64,
    ) -> Result<Vec<super::InboxAttempt>, CoreStoreError> {
        self.with_read(|c| {
            let ids = self.read_undelivered_inbox(EXPIRED_RUNNER_RECEIPT_IDS_SQL, |sql| {
                c.prepare(sql)?
                    .query_map(
                        params![
                            super::RUNNER_HEAD_ADAPTER,
                            now.saturating_sub(UNCONFIRMED_BOUND_MS)
                        ],
                        |r| r.get::<_, String>(0),
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?;
            ids.iter()
                .filter_map(|id| get_attempt(c, id).transpose())
                .collect()
        })
    }

    /// Apply the final probe only if a member still belongs to the same expired attempt.
    pub fn inbox_apply_expired_runner_receipt(
        &self,
        id: &str,
        outcome: &ReceiptOutcome,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("expired_runner_receipt", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let ids = tx.prepare(
                "SELECT i.item_id FROM inbox_attempt a JOIN inbox_item i USING(attempt_id)
                 WHERE a.attempt_id=?1 AND a.adapter=?2 AND i.target_kind='head' AND i.state='unconfirmed'
                 AND COALESCE(a.settled_at_ms,a.last_report_ms,a.sending_at_ms,a.created_at_ms)<=?3",
            )?.query_map(params![id, super::RUNNER_HEAD_ADAPTER, now.saturating_sub(UNCONFIRMED_BOUND_MS)], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if !ids.is_empty() {
                if matches!(outcome, ReceiptOutcome::Unknown) {
                    for item in ids {
                        reconcile_tx(&tx, &item, now)?;
                    }
                } else {
                    attempt::receipt_tx(&tx, id, outcome, now, "expired_runner_receipt")?;
                }
            }
            tx.commit()?;
            Ok(())
        })
    }

    /// Give every `unconfirmed` item a bounded end: landed when its delivery
    /// record proves delivery, pending when it proves the notice was never
    /// presented, and retired `undeliverable` once it has stayed unproven for
    /// [`UNCONFIRMED_BOUND_MS`]. Idempotent; runs every scheduler pass and
    /// takes the writer only when an item is due.
    pub fn inbox_reconcile_unconfirmed(
        &self,
        now: i64,
    ) -> Result<UnconfirmedReconcile, CoreStoreError> {
        let ids = self.with_read(|c| due(self, c, now))?;
        let mut report = UnconfirmedReconcile::default();
        for id in ids {
            // A landing receipt still settles all members of its attempt in one
            // transaction. Unrelated unconfirmed items never share that writer.
            let reconciled = self.with_inbox_writer("reconcile_unconfirmed", |c| {
                let tx = crate::board_generations::transaction_with_behavior(
                    c,
                    TransactionBehavior::Immediate,
                )?;
                let reconciled = reconcile_tx(&tx, &id, now)?;
                tx.commit_input()?;
                Ok(reconciled)
            })?;
            report.landed += reconciled.landed;
            report.returned += reconciled.returned;
            report.undeliverable += reconciled.undeliverable;
        }
        Ok(report)
    }
}

#[cfg(test)]
mod candidate_tests {
    use super::super::{InboxContext, InboxTarget};
    use super::*;
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};

    /// A young unconfirmed worker item can only end at the bound, so the
    /// per-pass walk leaves it alone until then.
    #[test]
    fn a_young_unconfirmed_worker_item_is_not_loaded_until_its_bound() {
        let scratch = crate::ScratchDir::new("inbox-unconfirmed-candidates");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "inbox-unconfirmed-candidates",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        store.with_conn(|c| {
            c.execute("INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,status_snapshot,time_created,time_updated)
                VALUES('worker','session','broca','running','running',1,1)", [])?;
            Ok(())
        }).unwrap();
        let item = store
            .inbox_insert(
                &InboxContext::core("worker_completion", Attention::Wake),
                &InboxTarget::Worker("worker".into()),
                &Notice::new("report", Content::text("report"), Attention::Wake),
                &[],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        store.with_conn(|c| {
            c.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                residence_epoch,delivery_mode,phase,created_at_ms,settled_at_ms)
                VALUES('inbox-settled','inbox-send_settled','worker','worker','wake','broca','{}',1,'steer_idle_start','settled',100,100)", [])?;
            c.execute("UPDATE inbox_item SET state='unconfirmed',attempt_id='inbox-settled' WHERE item_id=?1", [&item])?;
            Ok(())
        }).unwrap();
        let young = 100 + UNCONFIRMED_BOUND_MS - 1;
        assert!(!store
            .with_read(|c| candidates(&store, c, young))
            .unwrap()
            .contains(&item));
        let due = 100 + UNCONFIRMED_BOUND_MS;
        assert!(store
            .with_read(|c| candidates(&store, c, due))
            .unwrap()
            .contains(&item));
    }
}
