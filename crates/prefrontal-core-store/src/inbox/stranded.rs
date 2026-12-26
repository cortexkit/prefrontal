//! Retirement for undelivered items that no claim will ever reach.
//!
//! The claim transactions are where an item normally learns that its target
//! finished or that it expired: both checks run only over the candidates a
//! claim was issued for. Some items never become candidates:
//!
//! - An item for a worker that already ended. The generic claim refuses the
//!   target before reading any item (a terminal worker has no residence), and
//!   the follow-up claimant only calls the store when a `wake` item may start a
//!   run. The terminal transition itself only retires items when the task can
//!   never resume, and only `pending` ones. So an `ask_auto_resolved` (or any
//!   other report about the worker) for a completed worker that could still be
//!   resumed by its parent sat `pending` or `unconfirmed` forever.
//! - An item whose expiry passed while it was waiting. The scheduler starts a
//!   claim only for an unexpired item, so a target whose only pending items have
//!   expired is never claimed and its items are never retired as `expired`.
//! - A pending room fold covered by a room read or an earlier inbox delivery.
//! - An idle check-in from an activity episode that already ended. Snooze and
//!   wake policy can keep it out of claims even after it becomes obsolete.
//! - An item for a worker that ended in a state its parent could resume, after
//!   its work moved on: a newer execution of the same work item replaced it, or
//!   the work item was settled or cancelled. Nothing resumes that execution any
//!   more, so its items, including an awaited result or a parent's answer, can
//!   never be delivered. Neither settlement nor a retry finalizes the old
//!   manager task (finalizing is tied to reclaiming its checkout); they only
//!   mark the execution row, so the sweep reads that record.
//!
//! [`AlfonsoCoreStore::inbox_sweep_stranded`] runs on every scheduler pass and
//! retires these items with the same reasons the claims would give them. It
//! reads first and takes the writer only when something is due.

use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::{Connection, Transaction, TransactionBehavior};

use super::{attempt, claim, fold, load_item, InboxItem, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// How many items each sweep retires at most, so a large backlog cannot hold the
/// writer for long; the rest go on the next pass.
const SWEEP_BATCH: i64 = 200;

/// SQL truth value: the worker task whose id is `$task` ended and can never run
/// again because its work moved on. That holds when the task is in a terminal
/// state and its work-item execution is marked terminal (settled, or superseded
/// by a settlement, cancellation or relaunch), its work item is done or
/// cancelled, or a newer execution of the same work item exists. A newer
/// execution that ended without ever getting a session (a refused launch) does
/// not count: reopening the work resumes the older execution instead. Reopening
/// an older execution moves its row to the newest position and clears its
/// terminal mark, so a reopened execution no longer reads as superseded.
/// It is a macro, not a `const`, so `concat!` can build SQL constants from it.
macro_rules! worker_superseded_sql {
    ($task:literal) => {
        concat!(
            "EXISTS(SELECT 1 FROM manager_task st
               JOIN work_item_executions sx ON sx.background_task_id=st.background_task_id
                AND sx.adoption_state IS NULL
               JOIN work_items sw ON sw.id=sx.work_item_id
              WHERE st.background_task_id=",
            $task,
            "
                AND COALESCE(st.task_state,st.status_snapshot)
                    IN ('completed','error','cancelled','interrupt')
                AND (sx.terminal_state IS NOT NULL OR sw.status IN ('done','cancelled')
                  OR EXISTS(SELECT 1 FROM work_item_executions sn
                       JOIN manager_task snt ON snt.background_task_id=sn.background_task_id
                      WHERE sn.work_item_id=sx.work_item_id AND sn.adoption_state IS NULL
                        AND (sn.created_at,sn.id)>(sx.created_at,sx.id)
                        AND NOT (COALESCE(snt.task_state,snt.status_snapshot)
                                   IN ('completed','error','cancelled','interrupt')
                                 AND COALESCE(snt.session_id,'')=''))))"
        )
    };
}
pub(crate) use worker_superseded_sql;

/// SQL truth value over an `inbox_item` aliased `i`: the item targets a worker
/// that will never take it, so the sweep retires it once it is pending or
/// unconfirmed. This is the sweep's rule, and the diagnostics read uses the
/// same text so an item it reports as unretired is one the sweep should have
/// retired.
///
/// - An awaited result is kept while its task is not finalized and not
///   cancelled: an errored or completed worker can be resumed and should still
///   get its result (`awaited_work::delivery::worker_ended`).
/// - A parent's answer or a user's turn may revive a terminal worker, so it is
///   kept while the task is resumable (`claim::terminal_for`). A pending
///   permission result cannot start a new run and is not kept.
/// - Every other family retires once the task is terminal or missing.
/// - Every family retires when the worker's execution was superseded or its
///   work item closed ([`worker_superseded_sql`]).
macro_rules! worker_item_ended_sql {
    () => {
        concat!(
            "(i.target_kind='worker' AND (
               CASE WHEN i.family='awaited_work_result' THEN NOT EXISTS(
                   SELECT 1 FROM manager_task t WHERE t.background_task_id=i.target_id
                      AND t.finalized_at IS NULL
                      AND COALESCE(t.task_state,t.status_snapshot)<>'cancelled')
                 ELSE NOT EXISTS(
                   SELECT 1 FROM manager_task t WHERE t.background_task_id=i.target_id
                      AND COALESCE(t.task_state,t.status_snapshot)
                          NOT IN ('completed','error','cancelled','interrupt'))
                   AND (i.family NOT IN ('parent_answer_to_worker','user_message','user_answer')
                     OR (i.state='pending' AND json_extract(i.source_json,'$.currentness.kind')='permission_result')
                     OR NOT EXISTS(SELECT 1 FROM manager_task t WHERE t.background_task_id=i.target_id
                       AND NOT (t.worktree_reclaimed_at IS NOT NULL AND t.substrate IN ('broca','thalamus-opencode'))
                       AND t.finalized_at IS NULL AND COALESCE(t.session_id,'')!=''
                       AND (COALESCE(t.task_state,t.status_snapshot) IN ('completed','error')
                         OR (COALESCE(t.task_state,t.status_snapshot)='cancelled' AND t.terminal_reason='circuit_breaker')
                         OR (COALESCE(t.task_state,t.status_snapshot)='interrupt'
                             AND t.terminal_reason IN ('host_interrupted','broca_interrupted')))))
               END
               OR ",
            $crate::inbox::worker_superseded_sql!("i.target_id"),
            "))"
        )
    };
}
pub(crate) use worker_item_ended_sql;

/// Whether `item` targets a worker whose execution was superseded or whose work
/// item closed, so no resume will ever deliver it.
fn worker_superseded(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    let InboxTarget::Worker(task) = &item.target else {
        return Ok(false);
    };
    c.query_row(
        concat!("SELECT ", worker_superseded_sql!("?1")),
        [task],
        |r| r.get(0),
    )
}

/// What [`AlfonsoCoreStore::inbox_sweep_stranded`] retired.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StrandedSweep {
    /// Items for a terminal head, or notices that cannot restart a finished worker.
    pub target_terminal: usize,
    /// Pending items whose expiry passed before any claim took them.
    pub expired: usize,
    /// Pending room folds whose relevant events were acknowledged in the room.
    pub read_in_room: usize,
    /// Undelivered items no longer needed, including room folds already delivered.
    pub obsolete: usize,
}

impl StrandedSweep {
    pub fn total(&self) -> usize {
        self.target_terminal + self.expired + self.read_in_room + self.obsolete
    }
}

/// Why `item` should retire now, if it should.
fn retire_reason(
    c: &Connection,
    item: &InboxItem,
    now: i64,
    availability: &crate::head_availability::Availability,
) -> rusqlite::Result<Option<&'static str>> {
    if item.state == ItemState::Pending && item.family == super::account_continuation::FAMILY {
        let InboxTarget::Head(agent) = &item.target else {
            return Ok(None);
        };
        if super::account_continuation::AccountContinuations::load(c, agent)?.pending_claimable()
            != Some(item.item_id.as_str())
        {
            return Ok(None);
        }
    }
    match item.state {
        ItemState::Pending | ItemState::Unconfirmed
            if item.family == crate::awaited_work::delivery::AWAITED_WORK_RESULT
                && !claim::current(c, item)? =>
        {
            Ok(Some("obsolete"))
        }
        // A worker that ended cannot take status reports or pending tool
        // permission results for its old run.
        ItemState::Pending | ItemState::Unconfirmed
            if matches!(item.target, InboxTarget::Worker(_))
                && claim::terminal_for_item(c, item)? =>
        {
            Ok(Some("target_terminal"))
        }
        // A worker its parent could still resume keeps its items, unless its
        // work moved on to another execution or closed: then nothing resumes it.
        ItemState::Pending | ItemState::Unconfirmed if worker_superseded(c, item)? => {
            Ok(Some("obsolete"))
        }
        ItemState::Pending if super::dnd::expiry_passed(c, item, now, Some(availability))? => {
            Ok(Some("expired"))
        }
        ItemState::Pending => match fold::settled_reason(c, item)? {
            Some(reason) => Ok(Some(reason)),
            None if super::worker_notice::source_finished(c, item)? => Ok(Some("obsolete")),
            None => Ok(None),
        },
        _ => Ok(None),
    }
}

/// Undelivered items that may be due for retirement: worker items whose worker
/// will never take them ([`worker_item_ended_sql`]), pending items whose expiry
/// passed, and room folds a read or a delivery may have covered. The partial
/// index holds only undelivered rows, so this never walks the retained terminal
/// history. The worker condition repeats `claim::terminal_for_item` and
/// [`worker_superseded`] in SQL so notices that can restart a resumable worker
/// are not loaded every pass.
/// The expiry condition repeats `dnd::expiry_passed`: a move hold pauses every
/// item's expiry, and an open do-not-disturb episode pauses a peer message's.
pub(crate) const CANDIDATES_SQL: &str = concat!(
        "SELECT i.item_id FROM inbox_item i INDEXED BY inbox_item_undelivered_created_idx
          WHERE i.state IN ('pending','in_flight','unconfirmed')
            AND i.created_at_ms <= ?1
            AND (
              (i.state IN ('pending','unconfirmed') AND ",
        worker_item_ended_sql!(),
        ")
               OR (i.state='pending' AND i.expires_at_ms IS NOT NULL AND i.expires_at_ms <= ?1
                   AND NOT EXISTS(SELECT 1 FROM inbox_dnd_layer s WHERE i.target_kind='head'
                      AND s.agent_id=i.target_id AND s.layer='move_hold'
                      AND i.expires_at_ms>max(s.created_at_ms,i.created_at_ms))
                   AND NOT EXISTS(SELECT 1 FROM inbox_dnd_interval e WHERE i.target_kind='head'
                      AND i.family='peer_message' AND i.dnd_exempt=0
                      AND e.agent_id=i.target_id AND e.ended_at_ms IS NULL
                      AND i.expires_at_ms>max(e.started_at_ms,i.created_at_ms)))
               OR (i.state='pending' AND i.family='room_post' AND json_type(i.source_json,'$.room_fold')='object')
               OR (i.state='pending' AND i.target_kind='head'
                   AND i.family IN ('ask_wake','parent_question_reminder','worker_notice'))
              OR (i.state IN ('pending','unconfirmed') AND i.family='awaited_work_result'
                 AND NOT EXISTS(SELECT 1 FROM awaited_work w
                   WHERE w.module_id=json_extract(i.source_json,'$.module')
                     AND w.work_key=json_extract(i.source_json,'$.work_key') AND w.notice_inbox_id=i.item_id
                     AND (w.handed_progress_seq IS NOT NULL OR (w.state IN ('done','failed','lost')
                       AND w.delivered_at_ms IS NULL AND w.result_dropped_at_ms IS NULL))))
            )
          ORDER BY i.created_at_ms, i.insert_seq"
);

fn candidates(c: &Connection, now: i64) -> rusqlite::Result<Vec<String>> {
    c.prepare(CANDIDATES_SQL)?
        .query_map([now], |r| r.get::<_, String>(0))?
        .collect()
}

fn due(
    c: &Connection,
    now: i64,
    availability: &crate::head_availability::Availability,
) -> rusqlite::Result<Vec<(String, &'static str)>> {
    let mut due = Vec::new();
    for id in candidates(c, now)? {
        let Some(item) = load_item(c, &id)? else {
            continue;
        };
        if let Some(reason) = retire_reason(c, &item, now, availability)? {
            due.push((id, reason));
            if due.len() as i64 >= SWEEP_BATCH {
                break;
            }
        }
    }
    Ok(due)
}

fn sweep_tx(
    tx: &Transaction<'_>,
    id: &str,
    now: i64,
    availability: &crate::head_availability::Availability,
) -> rusqlite::Result<StrandedSweep> {
    let mut report = StrandedSweep::default();
    {
        // Judged again inside the writer: a claim or receipt may have moved the
        // item since the read.
        let Some(item) = load_item(tx, id)? else {
            return Ok(report);
        };
        match retire_reason(tx, &item, now, availability)? {
            Some("target_terminal") => {
                attempt::retire(tx, &item, "target_terminal", now)?;
                report.target_terminal += 1;
            }
            Some("expired") => {
                attempt::retire(tx, &item, "expired", now)?;
                report.expired += 1;
            }
            Some("read_in_room") => {
                attempt::retire(tx, &item, "read_in_room", now)?;
                report.read_in_room += 1;
            }
            Some("obsolete") => {
                attempt::retire(tx, &item, "obsolete", now)?;
                report.obsolete += 1;
            }
            Some(_) => unreachable!("retirement reasons are counted above"),
            None => {}
        }
    }
    Ok(report)
}

impl AlfonsoCoreStore {
    // Old terminal receipts predate inbox retirement. Drain a bounded batch per pass.
    // A delivery receipt can land after the read; recheck under the writer before retiring.
    fn inbox_sweep_terminal_agents(&self, now: i64) -> Result<usize, CoreStoreError> {
        let ids = self.with_read(|c| {
            c.prepare("SELECT i.item_id FROM inbox_item i INDEXED BY inbox_item_undelivered_created_idx
                WHERE i.state IN ('pending','in_flight','unconfirmed') AND i.target_kind='head'
                  AND EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=i.target_id AND a.terminal_reason IS NOT NULL)
                ORDER BY i.created_at_ms,i.insert_seq LIMIT ?1")?
                .query_map([SWEEP_BATCH], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut retired = 0;
        for id in ids {
            retired += self.with_inbox_writer("sweep_terminal_agents", |c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                let Some(item) = load_item(&tx, &id)? else {
                    return Ok(0);
                };
                if !matches!(
                    item.state,
                    ItemState::Pending | ItemState::InFlight | ItemState::Unconfirmed
                ) || !claim::target_terminal(&tx, &item.target)?
                {
                    return Ok(0);
                }
                attempt::retire(&tx, &item, "target_terminal", now)?;
                tx.commit()?;
                Ok(1)
            })?;
        }
        if retired > 0 {
            tracing::info!(
                retired,
                limit = SWEEP_BATCH,
                "inbox retired leftovers for terminal agents"
            );
        }
        Ok(retired)
    }

    /// Retire undelivered items no claim will reach: items for a finished
    /// worker that the notice cannot restart, or a terminal head (`target_terminal`), and pending
    /// items past their expiry (`expired`), or room folds already acknowledged
    /// by a room read (`read_in_room`), covered by an inbox delivery (`obsolete`),
    /// or idle check-ins from an ended activity episode (`obsolete`), and items
    /// for a resumable worker whose execution was superseded or whose work item
    /// closed (`obsolete`). Idempotent; runs every scheduler pass.
    pub fn inbox_sweep_stranded(&self, now: i64) -> Result<StrandedSweep, CoreStoreError> {
        let terminal_agents = self.inbox_sweep_terminal_agents(now)?;
        let ids = self.with_read(|c| due(c, now, &self.head_availability))?;
        let mut report = StrandedSweep {
            target_terminal: terminal_agents,
            ..StrandedSweep::default()
        };
        for (id, _) in ids {
            // Discovery can walk many live folds and check-ins. Only the selected
            // item is rechecked under the writer, and its retirement stays atomic.
            let retired = self.with_inbox_writer("sweep_stranded", |c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                let retired = sweep_tx(&tx, &id, now, &self.head_availability)?;
                tx.commit()?;
                Ok(retired)
            })?;
            report.target_terminal += retired.target_terminal;
            report.expired += retired.expired;
            report.read_in_room += retired.read_in_room;
            report.obsolete += retired.obsolete;
        }
        if report.total() > 0 {
            tracing::info!(
                target_terminal = report.target_terminal,
                expired = report.expired,
                read_in_room = report.read_in_room,
                obsolete = report.obsolete,
                "inbox retired items no claim would reach"
            );
        }
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{InboxContext, InboxTarget};
    use super::*;
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use rusqlite::params;

    fn hub_fold(generation: i64) -> (crate::ScratchDir, AlfonsoCoreStore, String) {
        let scratch = crate::ScratchDir::new("stranded-delivered-room-fold");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "stranded-delivered-room-fold",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("head", "opencode", "session-head")
            .unwrap();
        let id = store.with_conn(|c| {
            c.execute("UPDATE room_hub_store SET box_id='local-box'", [])?;
            c.execute("INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
                min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
                max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at,
                hub_mode,hub_origin_box,hub_history_through_seq)
                VALUES('room','channel','Room','opencode','poster','active',1,0,0,0,0,7200000,
                       'start_without',1,1,1,'hub','local-box',68)", [])?;
            c.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
                VALUES('room','opencode','session-head','head','chair','accepted',1,1,'agent:4:head')", [])?;
            add_post(c, generation)?;
            let id = super::super::adopt_d::insert_room_fold_conn(
                c, "room", "head", generation, 10, Attention::Wake, false, false,
            )?.unwrap();
            let item = load_item(c, &id)?.unwrap();
            assert!(fold::has_free(c, &item)?);
            Ok(id)
        }).unwrap();
        (scratch, store, id)
    }

    fn add_post(c: &Connection, seq: i64) -> rusqlite::Result<()> {
        c.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
            VALUES('room',?1,'post','agent','opencode','poster','{\"text\":\"A post\"}',10)", [seq])?;
        Ok(())
    }

    fn delivered_hub_fold() -> (crate::ScratchDir, AlfonsoCoreStore, String) {
        let fixture = hub_fold(67);
        fixture.1.with_conn(|c| {
            c.execute("UPDATE room_members SET inbox_delivered_seq=67 WHERE room_id='room' AND agent_id='head'", [])
        }).unwrap();
        fixture
    }

    fn wake_claim(id: &str) -> super::super::InboxClaim {
        use super::super::{ActivityObservation, ClaimTrigger, InboxClaim};
        InboxClaim {
            target: InboxTarget::Head("head".into()),
            candidate_ids: vec![id.to_owned()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "test".into(),
                sequence: 1,
                idle: true,
                capabilities: serde_json::json!({}),
            },
            ride_only_ids: vec![],
            now_ms: 20,
        }
    }

    #[test]
    fn delivered_hub_room_fold_retires_at_claim() {
        let (_scratch, store, id) = delivered_hub_fold();
        let request = wake_claim(&id);
        assert!(!store.inbox_claim_would_select(&request).unwrap());
        assert_eq!(
            store.inbox_get(&id).unwrap().unwrap().state,
            ItemState::Pending
        );
        assert_eq!(
            store.inbox_claim(&request).unwrap(),
            super::super::ClaimReply::NothingClaimable
        );
        let retired = store.inbox_get(&id).unwrap().unwrap();
        assert_eq!(
            (retired.state, retired.retired_reason.as_deref()),
            (ItemState::Retired, Some("obsolete"))
        );
        assert!(retired.attempt_id.is_none());
    }

    #[test]
    fn delivered_hub_room_fold_retires_in_sweep() {
        let (_scratch, store, id) = delivered_hub_fold();
        assert_eq!(store.inbox_sweep_stranded(20).unwrap().obsolete, 1);
        let retired = store.inbox_get(&id).unwrap().unwrap();
        assert_eq!(
            (retired.state, retired.retired_reason.as_deref()),
            (ItemState::Retired, Some("obsolete"))
        );
        assert!(retired.attempt_id.is_none());
        assert_eq!(store.inbox_sweep_stranded(20).unwrap().total(), 0);
    }

    #[test]
    fn delivered_hub_room_fold_receipt_retires_only_a_covered_edition() {
        use super::super::{BytesCommit, BytesReply, ClaimReply, ReceiptOutcome, RenderedMember};

        for newer_post in [false, true] {
            let (_scratch, store, older) = hub_fold(66);
            store.with_conn(|c| add_post(c, 67)).unwrap();
            let ClaimReply::Claimed(claim) = store.inbox_claim(&wake_claim(&older)).unwrap() else {
                panic!("the older edition should claim both posts");
            };
            let frozen = &claim.folds[0];
            assert_eq!(frozen.fold.generation, 66);
            assert_eq!(
                frozen.posts.iter().map(|p| p.seq).collect::<Vec<_>>(),
                [66, 67]
            );

            // Fanout can insert the next edition after the older edition claimed its post.
            let pending = store
                .with_conn(|c| {
                    super::super::adopt_d::insert_room_fold_conn(
                        c,
                        "room",
                        "head",
                        67,
                        10,
                        Attention::Wake,
                        false,
                        false,
                    )
                })
                .unwrap()
                .unwrap();
            assert_eq!(
                store.inbox_get(&pending).unwrap().unwrap().state,
                ItemState::Pending
            );
            if newer_post {
                store.with_conn(|c| add_post(c, 68)).unwrap();
                // Post 68 is above the pending generation but held out by the older reservation.
                assert_eq!(
                    store.inbox_claim(&wake_claim(&pending)).unwrap(),
                    ClaimReply::NothingClaimable
                );
                assert_eq!(store.inbox_sweep_stranded(20).unwrap().total(), 0);
            }
            let attempt_id = claim.attempt.attempt_id;
            assert_eq!(
                store
                    .inbox_commit_bytes(&BytesCommit {
                        attempt_id: attempt_id.clone(),
                        members: vec![RenderedMember {
                            item_id: older,
                            kept: true,
                            render_failed: false,
                            counted_only: false,
                        }],
                        bytes: b"digest".to_vec(),
                        bytes_hash: "digest-hash".into(),
                        wire_request: serde_json::json!({}),
                        named_unconfirmed: vec![],
                        ride_only_ids: vec![],
                        now_ms: 21,
                    })
                    .unwrap(),
                BytesReply::Ready
            );
            assert!(store.inbox_mark_sending(&attempt_id, 22).unwrap());
            assert_eq!(
                store
                    .inbox_receipt(&attempt_id, &ReceiptOutcome::Landed, 23)
                    .unwrap()
                    .changed_items,
                1
            );

            let item = store.inbox_get(&pending).unwrap().unwrap();
            assert!(item.attempt_id.is_none());
            if newer_post {
                assert_eq!(item.state, ItemState::Pending);
                assert_eq!(store.inbox_sweep_stranded(24).unwrap().total(), 0);
                let ClaimReply::Claimed(remainder) = store
                    .inbox_claim(&super::super::InboxClaim {
                        now_ms: 24,
                        ..wake_claim(&pending)
                    })
                    .unwrap()
                else {
                    panic!("the pending edition should still carry post 68");
                };
                assert_eq!(
                    remainder.folds[0]
                        .posts
                        .iter()
                        .map(|p| p.seq)
                        .collect::<Vec<_>>(),
                    [68]
                );
            } else {
                assert_eq!(
                    (item.state, item.retired_reason.as_deref()),
                    (ItemState::Retired, Some("obsolete"))
                );
            }
        }
    }

    #[test]
    fn stranded_room_folds_share_one_prepare_and_follow_the_ack_cursor() {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };

        let scratch = crate::ScratchDir::new("stranded-room-fold-prepares");
        let path = scratch.join("store.db");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "stranded-room-fold-prepares",
            path.to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("head", "opencode", "session-head")
            .unwrap();
        let expected = store.with_conn(|c| {
            c.execute("INSERT INTO room_residence_alias(harness,session_id,agent_id)
                VALUES('opencode','former-head','head')", [])?;
            let mut due = Vec::new();
            for i in 0..27 {
                let room = format!("room-{i}");
                c.execute("INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
                    min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
                    max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)
                    VALUES(?1,'meeting',?1,'opencode','chair','active',1,0,0,0,0,7200000,'start_without',1,1,1)", [&room])?;
                c.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
                    VALUES(?1,'opencode','session-head','head','member','accepted',1,1,'agent:4:head')", [&room])?;
                let author = match i { 0 => "session-head", i if i % 2 == 0 => "former-head", _ => "other" };
                c.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
                    VALUES(?1,1,'signal','agent','opencode',?2,'{\"kind\":\"REQUEST_STAGE\"}',1)", params![room, author])?;
                let id = super::super::adopt_d::insert_room_fold_conn(c, &room, "head", 1, 1, Attention::Ride, false, false)?.unwrap();
                if i % 2 == 0 {
                    due.push((id, "read_in_room"));
                }
            }
            Ok(due)
        }).unwrap();

        let prepares = Arc::new(AtomicUsize::new(0));
        {
            let mut reader =
                Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                    .unwrap();
            let counter = Arc::clone(&prepares);
            reader
                .authorizer(Some(move |context: AuthContext<'_>| {
                    // This column is referenced once in the fold query and nowhere
                    // else in discovery. SQLite authorizes reads at prepare time.
                    if matches!(
                        context.action,
                        AuthAction::Read {
                            table_name: "room_members",
                            column_name: "ack_cursor"
                        }
                    ) {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    Authorization::Allow
                }))
                .unwrap();
            assert_eq!(due(&reader, 2, &store.head_availability).unwrap(), expected);
        }
        assert_eq!(prepares.load(Ordering::Relaxed), 1);
        assert_eq!(store.inbox_sweep_stranded(2).unwrap().read_in_room, 14);
        assert_eq!(store.inbox_sweep_stranded(2).unwrap().read_in_room, 0);
        store
            .with_conn(|c| c.execute("UPDATE room_members SET ack_cursor=1", []))
            .unwrap();
        assert_eq!(store.inbox_sweep_stranded(2).unwrap().read_in_room, 13);
    }

    #[test]
    fn terminal_head_cannot_send_or_recover_an_attempt_claimed_while_live() {
        use super::super::{ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim};
        let scratch = crate::ScratchDir::new("inbox-terminal-attempt");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "inbox-terminal-attempt",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        store
            .register_inbox_test_head("head", "opencode", "session")
            .unwrap();
        let target = InboxTarget::Head("head".into());
        let id = store
            .inbox_insert(
                &InboxContext::core("test", Attention::Wake),
                &target,
                &Notice::new("message", Content::text("Hi"), Attention::Wake),
                &[],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        let residence = store.inbox_target_residence(&target).unwrap().unwrap();
        let ClaimReply::Claimed(claimed) = store
            .inbox_claim(&InboxClaim {
                target,
                candidate_ids: vec![id.clone()],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: residence.epoch,
                observation: ActivityObservation {
                    boot_id: "test".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: serde_json::json!({}),
                },
                ride_only_ids: vec![],
                now_ms: 2,
            })
            .unwrap()
        else {
            panic!("live head should be claimable");
        };
        let attempt_id = claimed.attempt.attempt_id;
        store.with_board_write_for_test(|c| {
            c.execute("UPDATE inbox_attempt SET phase='ready' WHERE attempt_id=?1", [&attempt_id])?;
            c.execute("UPDATE agent SET terminal_reason='deleted',terminal_at_ms=3 WHERE agent_id='head'", [])?;
            Ok(())
        }).unwrap();
        assert!(!store.inbox_mark_sending(&attempt_id, 4).unwrap());
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE inbox_attempt SET phase='sending' WHERE attempt_id=?1",
                    [&attempt_id],
                )
                .map(|_| ())
            })
            .unwrap();
        assert!(store.inbox_recover_attempts(4).unwrap().is_empty());
        assert_eq!(store.inbox_sweep_stranded(4).unwrap().target_terminal, 1);
        assert_eq!(
            store.inbox_get(&id).unwrap().unwrap().state,
            ItemState::Retired
        );
        assert_eq!(
            store.inbox_attempt(&attempt_id).unwrap().unwrap().phase,
            super::super::AttemptPhase::Settled
        );
    }

    #[test]
    fn a_resumable_workers_reviving_items_are_not_loaded_every_pass() {
        let scratch = crate::ScratchDir::new("inbox-resumable-worker");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "inbox-resumable-worker",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        store.with_conn(|c| {
            c.execute("INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,status_snapshot,time_created,time_updated)
                VALUES('worker','session','broca','running','running',1,1)", [])?;
            Ok(())
        }).unwrap();
        let target = InboxTarget::Worker("worker".into());
        let insert = |context: &InboxContext, key: &str| {
            store
                .inbox_insert(
                    context,
                    &target,
                    &Notice::new(key, Content::text(key), Attention::Wake),
                    &[],
                    1,
                )
                .unwrap()
                .unwrap()
                .item_id
                .unwrap()
        };
        let answer = insert(
            &InboxContext::parent_answer("parent", serde_json::json!({})),
            "answer",
        );
        let report = insert(
            &InboxContext::core("worker_completion", Attention::Wake),
            "report",
        );
        // A completed worker with its session can be resumed by the parent's answer.
        store.with_conn(|c| {
            c.execute("UPDATE manager_task SET task_state='completed',status_snapshot='completed' WHERE background_task_id='worker'", [])?;
            Ok(())
        }).unwrap();
        let loaded = store.with_read(|c| candidates(c, 10)).unwrap();
        assert!(!loaded.contains(&answer), "{loaded:?}");
        assert!(loaded.contains(&report), "{loaded:?}");
        assert_eq!(store.inbox_sweep_stranded(10).unwrap().target_terminal, 1);
        assert_eq!(
            store.inbox_get(&answer).unwrap().unwrap().state,
            ItemState::Pending
        );
        // Once the worker can no longer resume, the answer is a candidate again.
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET finalized_at=5 WHERE background_task_id='worker'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(store
            .with_read(|c| candidates(c, 10))
            .unwrap()
            .contains(&answer));
    }

    /// A broca worker that ran one execution of work item `wi` and ended in error
    /// with its session kept, so its parent could resume it. It holds a queued
    /// awaited result that is still current in the ledger, and a parent's answer.
    /// Returns the store with the result's and the answer's item ids.
    fn errored_worker_with_queued_items(label: &str) -> (AlfonsoCoreStore, String, String) {
        let scratch = crate::ScratchDir::new(label);
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            label,
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at)
                     VALUES('wi','task','errored leaf','in_progress','head',1,1)",
                    [],
                )?;
                add_execution(c, "old", "running", 1)
            })
            .unwrap();
        let target = InboxTarget::Worker("old".into());
        let insert = |context: &InboxContext, key: &str| {
            store
                .inbox_insert(
                    context,
                    &target,
                    &Notice::new(key, Content::text(key), Attention::Wake),
                    &[],
                    1,
                )
                .unwrap()
                .unwrap()
                .item_id
                .unwrap()
        };
        let result = insert(
            &InboxContext::core(
                crate::awaited_work::delivery::AWAITED_WORK_RESULT,
                Attention::Wake,
            ),
            "result",
        );
        let answer = insert(
            &InboxContext::parent_answer("parent", serde_json::json!({})),
            "answer",
        );
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE inbox_item SET source_json=json_set(source_json,'$.module','m','$.work_key','k')
                     WHERE item_id=?1",
                    [&result],
                )?;
                c.execute(
                    "INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,
                        opened_at_ms,ended_at_ms,notice_inbox_id)
                     VALUES('m','k','worker','old','job','done','i',1,2,?1)",
                    [&result],
                )?;
                c.execute(
                    "UPDATE manager_task SET task_state='error',status_snapshot='error',
                        terminal_reason='session_error' WHERE background_task_id='old'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        (store, result, answer)
    }

    fn add_execution(c: &Connection, task: &str, state: &str, at: i64) -> rusqlite::Result<()> {
        c.execute(
            "INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,status_snapshot,
                time_created,time_updated)
             VALUES(?1,'session-'||?1,'broca',?2,?2,?3,?3)",
            params![task, state, at],
        )?;
        c.execute(
            "INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at)
             VALUES('wex_'||?1,'wi',?1,?2)",
            params![task, at],
        )?;
        Ok(())
    }

    fn item_state(store: &AlfonsoCoreStore, id: &str) -> (ItemState, Option<String>) {
        let reason = store
            .with_read(|c| {
                c.query_row(
                    "SELECT retired_reason FROM inbox_item WHERE item_id=?1",
                    [id],
                    |r| r.get(0),
                )
            })
            .unwrap();
        (store.inbox_get(id).unwrap().unwrap().state, reason)
    }

    /// The diagnostics read's verdict per item: absent, or whether it is
    /// reported as an item the sweep should already have retired.
    fn diagnosed(store: &AlfonsoCoreStore, ids: &[&str]) -> Vec<Option<bool>> {
        let rows = store.diagnostics_stranded_inbox(10, 10).unwrap();
        ids.iter()
            .map(|id| {
                rows.iter()
                    .find(|row| row.item_id == *id)
                    .map(|row| row.target_ended)
            })
            .collect()
    }

    #[test]
    fn an_errored_resumable_workers_items_stay_and_are_not_reported() {
        let (store, result, answer) =
            errored_worker_with_queued_items("inbox-errored-resumable-worker");
        assert_eq!(store.inbox_sweep_stranded(10).unwrap().total(), 0);
        for id in [&result, &answer] {
            assert_eq!(item_state(&store, id), (ItemState::Pending, None));
        }
        // Waiting for the parent's resume is by design: neither stranded on a
        // live worker nor left behind by the sweep.
        assert_eq!(diagnosed(&store, &[&result, &answer]), [None, None]);
    }

    #[test]
    fn items_for_an_errored_execution_a_retry_superseded_retire() {
        let (store, result, answer) = errored_worker_with_queued_items("inbox-superseded-worker");
        store
            .with_conn(|c| add_execution(c, "retry", "running", 5))
            .unwrap();
        // The diagnostics read and the sweep agree that these are leftovers.
        assert_eq!(
            diagnosed(&store, &[&result, &answer]),
            [Some(true), Some(true)]
        );
        assert_eq!(store.inbox_sweep_stranded(10).unwrap().obsolete, 2);
        for id in [&result, &answer] {
            assert_eq!(
                item_state(&store, id),
                (ItemState::Retired, Some("obsolete".into()))
            );
        }
        assert_eq!(diagnosed(&store, &[&result, &answer]), [None, None]);
    }

    #[test]
    fn items_for_an_errored_execution_whose_work_item_settled_retire() {
        let (store, result, answer) = errored_worker_with_queued_items("inbox-settled-item-worker");
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE work_items SET status='done',completed_at=6,updated_at=6 WHERE id='wi'",
                    [],
                )
            })
            .unwrap();
        assert_eq!(
            diagnosed(&store, &[&result, &answer]),
            [Some(true), Some(true)]
        );
        assert_eq!(store.inbox_sweep_stranded(10).unwrap().obsolete, 2);
        for id in [&result, &answer] {
            assert_eq!(
                item_state(&store, id),
                (ItemState::Retired, Some("obsolete".into()))
            );
        }
    }

    /// A newer launch that ended without ever getting a session was refused,
    /// and reopening the work resumes the older execution, so it supersedes
    /// nothing.
    #[test]
    fn a_refused_newer_launch_does_not_supersede_the_resumable_execution() {
        let (store, result, answer) =
            errored_worker_with_queued_items("inbox-refused-relaunch-worker");
        store
            .with_conn(|c| {
                add_execution(c, "refused", "error", 5)?;
                c.execute(
                    "UPDATE manager_task SET session_id=NULL WHERE background_task_id='refused'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(store.inbox_sweep_stranded(10).unwrap().total(), 0);
        for id in [&result, &answer] {
            assert_eq!(item_state(&store, id), (ItemState::Pending, None));
        }
    }

    #[test]
    fn terminal_agent_backlog_is_bounded_and_live_items_are_untouched() {
        let scratch = crate::ScratchDir::new("inbox-terminal-backlog");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "inbox-terminal-backlog",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        let mut ended = Vec::new();
        let mut live = Vec::new();
        for head in 0..5 {
            let agent = format!("head-{head}");
            store
                .register_inbox_test_head(&agent, "opencode", &format!("session-{head}"))
                .unwrap();
            for n in 0..51 {
                let id = store
                    .inbox_insert(
                        &InboxContext::core("test", Attention::Wake),
                        &InboxTarget::Head(agent.clone()),
                        &Notice::new(format!("message-{n}"), Content::text("Hi"), Attention::Wake),
                        &[],
                        1,
                    )
                    .unwrap()
                    .unwrap()
                    .item_id
                    .unwrap();
                if head == 4 {
                    live.push(id);
                } else {
                    ended.push(id);
                }
            }
            if head != 4 {
                store.with_board_write_for_test(|c| c.execute("UPDATE agent SET terminal_reason='deleted',terminal_at_ms=2 WHERE agent_id=?1", [&agent]).map(|_| ())).unwrap();
            }
        }
        for (id, state) in ended.iter().zip(["in_flight", "unconfirmed"]) {
            store
                .with_conn(|c| {
                    c.execute(
                        "UPDATE inbox_item SET state=?2 WHERE item_id=?1",
                        params![id, state],
                    )
                    .map(|_| ())
                })
                .unwrap();
        }
        // Even before repair, a stale live residence must not make a terminal head stranded.
        assert_eq!(
            store.diagnostics_stranded_inbox(3, 3).unwrap().len(),
            live.len()
        );
        assert_eq!(store.inbox_sweep_stranded(3).unwrap().target_terminal, 200);
        assert_eq!(store.inbox_sweep_stranded(4).unwrap().target_terminal, 4);
        assert_eq!(store.inbox_sweep_stranded(5).unwrap().total(), 0);
        for id in ended {
            let item = store.inbox_get(&id).unwrap().unwrap();
            assert_eq!(item.state, ItemState::Retired);
            assert_eq!(item.retired_reason.as_deref(), Some("target_terminal"));
        }
        for id in live {
            assert_eq!(
                store.inbox_get(&id).unwrap().unwrap().state,
                ItemState::Pending
            );
        }
    }
}
