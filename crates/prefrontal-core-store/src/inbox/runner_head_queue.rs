use super::{
    attempt, claim, load_item, InboxAttempt, InboxItem, InboxTarget, ReceiptOutcome, ReturnCause,
    RUNNER_HEAD_ADAPTER, RUNNER_HEAD_QUEUE,
};
use crate::{runner_head::RunnerHeadSubscriptionBinding, AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};

// A busy room otherwise turns every post into a turn. Only idle starts wait;
// next-step deliveries and messages on a running head's tool results do not wait.
const ORDINARY_IDLE_COALESCE_MS: i64 = 60_000;
pub(super) const ORDINARY_QUEUE_GRACE_MS: i64 = 15 * 60_000;
const PEER_READ_RETRACT_INTERVAL_MS: i64 = 60_000;

// Keep checks for pending and already-submitted notices on the same clock.
macro_rules! paused_queue_diagnostic_after_sql {
    ($observation:ident) => {
        concat!(
            "coalesce(json_extract(",
            stringify!($observation),
            ".observation_json,'$.paused_run.next_ms')+3600000,",
            "json_extract(",
            stringify!($observation),
            ".observation_json,'$.paused_run.since_ms')+86400000)"
        )
    };
}
pub(crate) use paused_queue_diagnostic_after_sql;

macro_rules! runner_orphan_filter {
    () => {
        " FROM inbox_attempt a WHERE a.adapter=?1 AND a.phase='sending' AND a.body_cleared=0
          AND a.send_returned_at_ms IS NULL
           AND a.attempt_id IN (SELECT value FROM json_each(?2))
          AND NOT EXISTS(SELECT 1 FROM agent h WHERE h.agent_id=a.target_id
                         AND a.target_kind='head' AND h.terminal_reason IS NOT NULL)"
    };
}

const LAST_RUNNER_HEAD_SEND_SQL: &str =
    "SELECT (SELECT a.sending_at_ms FROM inbox_attempt a INDEXED BY inbox_head_last_send_idx
     WHERE a.target_kind='head' AND a.sending_at_ms IS NOT NULL
     AND a.target_id=?1 AND a.residence_epoch=?2 AND a.adapter=?3
     AND EXISTS(SELECT 1 FROM inbox_item i WHERE i.attempt_id=a.attempt_id
         AND i.state IN ('in_flight','landed','unconfirmed'))
     ORDER BY a.sending_at_ms DESC LIMIT 1)";

#[cfg(test)]
mod last_send_tests {
    use super::*;
    use rusqlite::functions::FunctionFlags;
    use std::sync::{atomic::AtomicUsize, atomic::Ordering::SeqCst, Arc};

    #[test]
    fn last_send_visits_only_the_newest_retained_attempt() {
        // A head with a large retained attempt history must not make every idle
        // claim fold MAX over that history. Count item visits to pin the seek.
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE inbox_attempt(attempt_id TEXT PRIMARY KEY, target_kind TEXT,
                target_id TEXT, residence_epoch INTEGER, adapter TEXT, sending_at_ms INTEGER,
                phase TEXT);
             CREATE INDEX inbox_attempt_target ON inbox_attempt(target_kind,target_id,phase);
             CREATE TABLE retained_items(attempt_id TEXT, state TEXT);
             CREATE INDEX retained_item_attempt ON retained_items(attempt_id);
             CREATE VIEW inbox_item AS SELECT attempt_id, visit_item(state) AS state FROM retained_items;",
        )
        .unwrap();
        // Apply the registered seek migration, so omitting it also loses the bound.
        c.execute_batch(&crate::baseline::object_sql("inbox_head_last_send_idx"))
            .unwrap();
        let visits = Arc::new(AtomicUsize::new(0));
        let counted = visits.clone();
        c.create_scalar_function("visit_item", 1, FunctionFlags::SQLITE_UTF8, move |ctx| {
            counted.fetch_add(1, SeqCst);
            ctx.get::<String>(0)
        })
        .unwrap();
        for n in 0..500 {
            c.execute(
                "INSERT INTO inbox_attempt VALUES(?1,'head','head',1,'runner',?2,'settled')",
                rusqlite::params![format!("attempt-{n}"), n],
            )
            .unwrap();
            c.execute(
                "INSERT INTO retained_items VALUES(?1,?2)",
                rusqlite::params![
                    format!("attempt-{n}"),
                    if n == 499 { "retired" } else { "landed" }
                ],
            )
            .unwrap();
        }
        c.execute_batch(
            "INSERT INTO inbox_attempt VALUES('wrong-epoch','head','head',2,'runner',900,'settled');
             INSERT INTO inbox_attempt VALUES('wrong-adapter','head','head',1,'opencode',901,'settled');
             INSERT INTO inbox_attempt VALUES('unsent','head','head',1,'runner',NULL,'claimed');
             INSERT INTO retained_items VALUES('wrong-epoch','landed'),('wrong-adapter','landed'),('unsent','in_flight');",
        )
        .unwrap();
        let last_send: Option<i64> = c
            .query_row(
                LAST_RUNNER_HEAD_SEND_SQL,
                rusqlite::params!["head", 1, RUNNER_HEAD_ADAPTER],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(last_send, Some(498));
        assert!(
            visits.load(SeqCst) <= 2,
            "visited {} inbox rows instead of only the newest retired and retained attempts",
            visits.load(SeqCst)
        );
        assert_eq!(
            c.query_row(
                LAST_RUNNER_HEAD_SEND_SQL,
                rusqlite::params!["missing", 1, RUNNER_HEAD_ADAPTER],
                |r| r.get::<_, Option<i64>>(0)
            )
            .unwrap(),
            None
        );
    }
}

/// Whether an idle head can be waiting for just this before it goes on: a question
/// that ended without an answer, a lookup it started itself, the note after its own
/// blocked reply, or the prompt after a restart or a move cut its turn off.
fn head_waits_for(family: &str) -> bool {
    matches!(
        family,
        "ask_auto_resolved"
            | "awaited_work_result"
            | "sidekick_answer"
            | super::safety_filter::FAMILY
            | super::restart_cut::FAMILY
            | super::move_wait::FAMILY
    )
}

pub(super) fn idle_coalescing_deadline(
    c: &Connection,
    target: &InboxTarget,
    epoch: i64,
    items: &[InboxItem],
    now: i64,
) -> rusqlite::Result<Option<i64>> {
    let InboxTarget::Head(head) = target else {
        return Ok(None);
    };
    if items.is_empty()
        || items
            .iter()
            .any(|item| !ordinary_queue_item(item) || head_waits_for(&item.family))
    {
        return Ok(None);
    }
    let reading: Option<String> = c
        .query_row(
            "SELECT observation_json FROM runner_head_observation WHERE agent_id=?1",
            [head],
            |row| row.get(0),
        )
        .optional()?;
    let reading: crate::runner_head::RunnerHeadObservation =
        reading.map(super::decode).transpose()?.unwrap_or_default();
    if reading.busy == Some(true) {
        return Ok(None);
    }
    let last_send: Option<i64> = c.query_row(
        LAST_RUNNER_HEAD_SEND_SQL,
        rusqlite::params![head, epoch, RUNNER_HEAD_ADAPTER],
        |row| row.get(0),
    )?;
    let first_arrival = items
        .iter()
        .map(|item| {
            item.source["room_fold"]["first_pending_at_ms"]
                .as_i64()
                .unwrap_or(item.created_at_ms)
        })
        .min()
        .unwrap();
    // A turn that ended because no account could pay did no work, so nobody has anything to
    // answer. Its end starts no wait, or a head would stand still after a change of its model.
    let ended_without_account = reading.last_finished_run.is_some()
        && reading.last_finished_run == reading.last_account_wait_run;
    let anchor = if ended_without_account {
        first_arrival
    } else {
        first_arrival
            .max(last_send.unwrap_or(i64::MIN))
            .max(reading.last_turn_end_ms.unwrap_or(i64::MIN))
    };
    let deadline = anchor.saturating_add(ORDINARY_IDLE_COALESCE_MS);
    Ok((now < deadline).then_some(deadline))
}

fn revocable(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    match item.family.as_str() {
        "parent_question_reminder"
        | "worker_stall_notice"
        | crate::sidekick_progress::SPEND_PAUSE_INBOX_FAMILY
        | crate::unshipped_work_notices::INBOX_FAMILY => Ok(true),
        "worker_notice" => Ok(item.source["task_id"].is_string()),
        super::chat::FAMILY => Ok(super::chat::is_revoked(item)),
        "ask_wake" if item.source["permission_unanswerable"] != true => {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1
                 AND (purpose='tool_permission' OR (recipient_kind='parent_session' AND task_id IS NOT NULL)))",
                [item.source["key"].as_str()],
                |row| row.get(0),
            )
        }
        _ => Ok(false),
    }
}

pub(super) fn ordinary_queue_item(item: &InboxItem) -> bool {
    !item.is_user_turn()
        && !super::runner_delivery::urgent_worker_notice(&item.family, &item.source)
        && !super::runner_delivery::carries_person_words(&item.family)
        && super::runner_delivery::group(&item.family, &item.source, item.notice.attention)
            != Some(super::runner_delivery::Group::NextStep)
}

pub(super) fn is_busy(c: &Connection, target: &InboxTarget) -> rusqlite::Result<bool> {
    let InboxTarget::Head(head) = target else {
        return Ok(false);
    };
    c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM runner_head_observation
        WHERE agent_id=?1 AND json_extract(observation_json,'$.busy')=1)",
    )?
    .query_row([head], |row| row.get(0))
}

// The next-step flag marks the items excluded by ordinary_queue_item.
// Share the slot predicate with diagnostics so they name the sends that would
// still hold the ordinary lane if their grace period had not expired.
macro_rules! ordinary_queue_owner {
    () => {
        " AND a.body_cleared=0 AND a.trigger<>'user_input'
          AND NOT (coalesce(json_extract(o.observation_json,'$.busy'),1)=0
              AND coalesce(json_extract(o.observation_json,'$.observed_at_ms'),0)>a.created_at_ms)
          AND coalesce(json_extract(a.wire_request_json,'$._core_inbox_delivery') NOT IN ('h','r'),1)
          AND json_type(a.wire_request_json,'$._core_inbox_keep') IS NOT 'true'
          AND NOT EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i USING(item_id)
              WHERE m.attempt_id=a.attempt_id AND i.attempt_id=a.attempt_id
                AND i.state='in_flight' AND i.runner_next_step=1)"
    };
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum OrdinaryQueueSlot {
    Free,
    Held { paused: bool },
    Overdue,
}

/// A pending plain send batches ordinary wakes until a newer idle observation
/// or the grace period expires. An overdue owner still owns its items, but a
/// new plain send can reserve the slot without waiting for the old receipt.
pub(super) fn queue_slot(
    c: &Connection,
    target: &InboxTarget,
    epoch: i64,
    now: i64,
    check_owners: bool,
) -> rusqlite::Result<OrdinaryQueueSlot> {
    let InboxTarget::Head(head) = target else {
        return Ok(OrdinaryQueueSlot::Free);
    };
    let slot: Option<i64> = c
        .prepare_cached(concat!(
            "SELECT CASE WHEN (SELECT json_type(observation_json,'$.paused_run')='object'
                 FROM runner_head_observation WHERE agent_id=?1) THEN 2 WHEN NOT ?6 THEN NULL ELSE (
             SELECT min(a.phase='sending' AND coalesce(a.send_returned_at_ms<=?5,0))
         FROM inbox_attempt a
         LEFT JOIN runner_head_observation o ON o.agent_id=a.target_id
         WHERE a.target_kind='head' AND a.target_id=?1 AND a.residence_epoch=?2
           AND a.adapter=?3 AND a.phase IN ('claimed','ready','sending') AND a.delivery_mode=?4",
            ordinary_queue_owner!(),
            ") END",
        ))?
        .query_row(
            rusqlite::params![
                head,
                epoch,
                RUNNER_HEAD_ADAPTER,
                RUNNER_HEAD_QUEUE,
                now.saturating_sub(ORDINARY_QUEUE_GRACE_MS),
                check_owners,
            ],
            |row| row.get(0),
        )?;
    Ok(match slot {
        None => OrdinaryQueueSlot::Free,
        Some(0) => OrdinaryQueueSlot::Held { paused: false },
        Some(1) => OrdinaryQueueSlot::Overdue,
        Some(_) => OrdinaryQueueSlot::Held { paused: true },
    })
}

pub struct OverdueRunnerQueueOwner {
    pub agent_id: String,
    pub attempt_id: String,
    pub send_id: String,
    pub returned_at_ms: i64,
    /// When the runner last said that it still holds the send.
    pub last_report_ms: Option<i64>,
}

fn revocable_currentness(c: &Connection, item: &InboxItem) -> rusqlite::Result<Option<bool>> {
    if item.family == super::adopt_a::WORKER_COMPLETION {
        // A superseded refusal has no worker output to preserve. Leave other
        // completions alone: a later attempt does not erase their warnings.
        return Ok(super::adopt_a::superseded_launch_refusal(c, item)?.then_some(false));
    }
    if !revocable(c, item)? {
        return Ok(None);
    }
    if !claim::current(c, item)? {
        return Ok(Some(false));
    }
    if item.family != "worker_stall_notice" {
        return Ok(Some(true));
    }
    let Some(task) = item.source["task_id"].as_str() else {
        return Ok(Some(true));
    };
    // An answer can release the worker before its next activity update clears
    // the stall verdict. A queued alert must not outlive that resolution.
    let resolved: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM ask_requests WHERE task_id=?1 AND asked_at<=?2
        AND (answered_at>?2 OR canceled_at>?2 OR auto_proceeded_at>?2 OR consumed_at>?2 OR resolution_at>?2))",
        rusqlite::params![task,item.created_at_ms], |row| row.get(0))?;
    Ok(Some(!resolved))
}

pub(super) fn queued_members_current(c: &Connection, id: &str) -> rusqlite::Result<Option<bool>> {
    let mut current = None;
    for member in attempt::member_ids(c, id)? {
        let Some(item) = load_item(c, &member)? else {
            continue;
        };
        if item.attempt_id.as_deref() != Some(id) || item.state != ItemState::InFlight {
            continue;
        }
        if let Some(revocable_current) = revocable_currentness(c, &item)? {
            current = Some(current.unwrap_or(true) && revocable_current);
        }
        if !super::fold::snapshot_current(c, &item, id)? {
            return Ok(Some(false));
        }
    }
    Ok(current)
}

fn queue_state(c: &Connection, id: &str) -> rusqlite::Result<Option<bool>> {
    // Timing changes admission order, not the requirement for a delivery
    // receipt. Urgent next-step and tool-result sends can also stay pending.
    let queue: Option<bool> = c
        .prepare_cached("SELECT delivery_mode=?2 FROM inbox_attempt WHERE attempt_id=?1")?
        .query_row(rusqlite::params![id, RUNNER_HEAD_QUEUE], |row| row.get(0))
        .optional()?;
    Ok(queued_members_current(c, id)?.or(queue.filter(|queued| *queued)))
}

fn peer_read_retract_due(c: &Connection, id: &str, now: i64) -> rusqlite::Result<bool> {
    // Inspect the frozen bundle, not just the members we still own. A notice
    // can stop being current without disappearing from the runner's copy.
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_attempt a WHERE a.attempt_id=?1
           AND a.adapter=?3 AND a.delivery_mode=?4 AND a.trigger!='user_input'
           AND a.phase='sending' AND a.body_cleared=0 AND a.send_returned_at_ms IS NOT NULL
           AND a.peer_read_retract_after_ms<=?2
           AND EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i USING (item_id)
             WHERE m.attempt_id=?1 AND m.kept=1 AND m.peer_read_at_ms IS NOT NULL
               AND i.attempt_id=?1 AND i.state='in_flight')
           AND NOT EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i USING (item_id)
             WHERE m.attempt_id=?1 AND m.kept=1 AND i.family!='peer_message')
           AND NOT EXISTS(SELECT 1 FROM inbox_attempt_notice n JOIN inbox_item i USING (item_id)
             WHERE n.attempt_id=?1 AND i.family!='peer_message'))",
        rusqlite::params![id, now, RUNNER_HEAD_ADAPTER, RUNNER_HEAD_QUEUE],
        |row| row.get(0),
    )
}

pub struct RunnerHeadQueuedSend {
    pub attempt_id: String,
    pub agent_id: String,
    pub paused: bool,
}

fn queued_head_sends(c: &Connection) -> rusqlite::Result<Vec<RunnerHeadQueuedSend>> {
    c.prepare_cached("SELECT a.attempt_id, a.target_id,
                 coalesce(json_type(o.observation_json,'$.paused_run')='object',0)
         FROM inbox_attempt a LEFT JOIN runner_head_observation o ON o.agent_id=a.target_id
         WHERE a.adapter=?1 AND a.target_kind='head' AND a.phase='sending'
           AND a.body_cleared=0 AND a.send_returned_at_ms IS NOT NULL
           AND NOT EXISTS(SELECT 1 FROM agent h WHERE h.agent_id=a.target_id AND h.terminal_reason IS NOT NULL)
         ORDER BY a.created_at_ms,a.attempt_id")?
        .query_map([RUNNER_HEAD_ADAPTER], |row| Ok(RunnerHeadQueuedSend {
            attempt_id: row.get(0)?, agent_id: row.get(1)?, paused: row.get(2)?,
        }))?
        .collect()
}

// Few heads are paused, so start with them. The store has no ANALYZE statistics
// that would tell SQLite this; left to choose, it reads every head's binding
// row and pending items first.
const RUNNER_PAUSE_HOLDS_SQL: &str =
    "SELECT b.agent_id,b.runner_module,b.harness,b.native_session,b.project_root,
        b.plan_identity,b.adopted_at_ms,
        json_extract(o.observation_json,'$.paused_run.run_id'),
        json_extract(o.observation_json,'$.paused_run.waiting_send'),
        json_extract(o.observation_json,'$.paused_run.since_ms'),
        (SELECT min(max(i.created_at_ms,coalesce(i.deliver_after_ms,i.created_at_ms)))
           FROM inbox_item i WHERE i.target_kind='head' AND i.target_id=b.agent_id
             AND i.state='pending' AND i.runner_next_step=0 AND i.attention='wake')
          AS first_waiting
  FROM runner_head_observation o
  CROSS JOIN runner_head_binding b INDEXED BY runner_head_binding_narrow USING(agent_id)
  CROSS JOIN agent a USING(agent_id)
  WHERE json_type(o.observation_json,'$.paused_run')='object'
    AND a.terminal_reason IS NULL AND a.residence_state='live'
    AND a.residence_harness=b.harness AND b.adopted_at_ms IS NOT NULL
    AND json_extract(a.residence_address_json,'$.session')=b.native_session
    AND first_waiting IS NOT NULL";

#[cfg(test)]
mod pause_holds_tests;

impl AlfonsoCoreStore {
    /// Recheck the head only when a plain send queued without a known busy run
    /// or pause, and only on the binding that accepted the send.
    pub fn inbox_runner_head_unexpected_pending(
        &self,
        id: &str,
    ) -> Result<Option<RunnerHeadSubscriptionBinding>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(concat!(
                "SELECT b.agent_id,b.runner_module,b.harness,b.native_session,b.project_root,
                        b.plan_identity,b.adopted_at_ms
                 FROM inbox_attempt a JOIN runner_head_binding b ON b.agent_id=a.target_id
                 JOIN agent h ON h.agent_id=b.agent_id AND h.residence_epoch=a.residence_epoch
                 LEFT JOIN runner_head_observation o ON o.agent_id=b.agent_id
                 WHERE a.attempt_id=?1 AND a.target_kind='head' AND a.adapter=?2
                   AND a.phase='sending' AND a.delivery_mode=?3
                   AND h.terminal_reason IS NULL AND h.residence_state='live'
                   AND b.adopted_at_ms IS NOT NULL AND h.residence_harness=b.harness
                   AND json_extract(h.residence_address_json,'$.session')=b.native_session
                   AND json_extract(a.address_json,'$.session')=b.native_session
                   AND json_extract(a.address_json,'$.runner_module')=b.runner_module
                   AND json_extract(a.address_json,'$.harness')=b.harness
                   AND json_extract(a.address_json,'$.project_root')=b.project_root
                   AND coalesce(json_extract(o.observation_json,'$.busy'),0)=0
                   AND json_type(o.observation_json,'$.paused_run') IS NOT 'object'",
                ordinary_queue_owner!(),
            ))?
            .query_row(
                rusqlite::params![id, RUNNER_HEAD_ADAPTER, RUNNER_HEAD_QUEUE],
                RunnerHeadSubscriptionBinding::from_row,
            )
            .optional()
        })
    }

    /// Read whether an earlier plain-queue send still reserves this head's next
    /// ordinary position, without entering the claim writer transaction.
    pub fn inbox_runner_head_queue_held(
        &self,
        target: &InboxTarget,
        epoch: i64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            Ok(matches!(
                queue_slot(c, target, epoch, now, true)?,
                OrdinaryQueueSlot::Held { .. }
            ))
        })
    }

    /// One clock per head, however many ordinary items have to wait there.
    pub fn inbox_runner_head_pause_holds(
        &self,
    ) -> Result<
        Vec<(
            RunnerHeadSubscriptionBinding,
            String,
            Option<String>,
            i64,
            i64,
        )>,
        CoreStoreError,
    > {
        self.with_inbox_reader("runner_pause_holds", |c| {
            c.prepare_cached(RUNNER_PAUSE_HOLDS_SQL)?
                .query_map([], |row| {
                    Ok((
                        RunnerHeadSubscriptionBinding::from_row(row)?,
                        row.get(7)?,
                        row.get(8)?,
                        row.get(9)?,
                        row.get(10)?,
                    ))
                })?
                .collect()
        })
    }

    /// Identify current plain-queue owners whose grace period ended without a receipt.
    pub fn inbox_overdue_runner_queue_owners(
        &self,
        now: i64,
    ) -> Result<Vec<OverdueRunnerQueueOwner>, CoreStoreError> {
        self.with_inbox_reader("overdue_runner_queue_owners", |c| {
            c.prepare_cached(concat!(
                "SELECT a.target_id,a.attempt_id,a.send_id,a.send_returned_at_ms,a.last_report_ms
                 FROM inbox_attempt a
                 JOIN agent h ON h.agent_id=a.target_id AND h.residence_epoch=a.residence_epoch
                 LEFT JOIN runner_head_observation o ON o.agent_id=a.target_id
                 WHERE a.target_kind='head' AND a.adapter=?1 AND a.delivery_mode=?2 AND a.phase='sending'
                    AND a.send_returned_at_ms<=?3 AND h.terminal_reason IS NULL AND h.residence_state='live'
                    AND coalesce(", paused_queue_diagnostic_after_sql!(o), "<=?4,1)",
                ordinary_queue_owner!(),
                " ORDER BY a.send_returned_at_ms,a.attempt_id"
            ))?
            .query_map(rusqlite::params![RUNNER_HEAD_ADAPTER, RUNNER_HEAD_QUEUE, now.saturating_sub(ORDINARY_QUEUE_GRACE_MS), now], |row| {
                Ok(OverdueRunnerQueueOwner {
                    agent_id: row.get(0)?,
                    attempt_id: row.get(1)?,
                    send_id: row.get(2)?,
                    returned_at_ms: row.get(3)?,
                    last_report_ms: row.get(4)?,
                })
            })?
            .collect()
        })
    }

    /// Runner queue sends remain open until delivery is confirmed. Worker questions,
    /// progress notices and room snapshots can grow stale while they wait.
    /// Discovery and currentness reads do not reserve the inbox writer.
    pub fn inbox_runner_head_queue_state(&self, id: &str) -> Result<Option<bool>, CoreStoreError> {
        self.with_read(|c| queue_state(c, id))
    }

    pub fn inbox_runner_head_queued_attempts(&self) -> Result<Vec<InboxAttempt>, CoreStoreError> {
        self.with_inbox_reader("runner_queued", |c| {
            queued_head_sends(c)?
                .iter()
                .map(|send| {
                    attempt::get_attempt(c, &send.attempt_id)
                        .map(|a| a.expect("selected attempt exists"))
                })
                .collect()
        })
    }

    /// Attempt and head IDs, without the send body. Unknown admissions also
    /// need a receipt, even when they are not ordinary queued bundles.
    pub fn inbox_runner_head_queued_ids(&self) -> Result<Vec<(String, String)>, CoreStoreError> {
        Ok(self
            .inbox_runner_head_queued_sends()?
            .into_iter()
            .map(|send| (send.attempt_id, send.agent_id))
            .collect())
    }

    pub fn inbox_runner_head_queued_sends(
        &self,
    ) -> Result<Vec<RunnerHeadQueuedSend>, CoreStoreError> {
        self.with_inbox_reader("runner_queued", queued_head_sends)
    }

    /// The sends of one stay of a head in a session that have no outcome yet,
    /// oldest first.
    pub fn inbox_runner_head_open_sends(
        &self,
        head: &str,
        epoch: i64,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(
                "SELECT attempt_id FROM inbox_attempt
                 WHERE target_kind='head' AND target_id=?1 AND phase='sending'
                   AND residence_epoch=?2 AND adapter=?3 AND body_cleared=0
                 ORDER BY created_at_ms,attempt_id",
            )?
            .query_map(rusqlite::params![head, epoch, RUNNER_HEAD_ADAPTER], |row| {
                row.get(0)
            })?
            .collect()
        })
    }

    /// Find runner sends that actually included the addressed question's current text.
    /// A send ID only identifies something to probe; it does not prove delivery.
    pub fn inbox_runner_head_ask_sends(
        &self,
        binding: &crate::runner_head::RunnerHeadSubscriptionBinding,
        ask_id: &str,
        revision: i64,
        call_at_ms: i64,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            let Some(ask) = crate::ask::get_ask_conn(c, ask_id)? else {
                return Ok(Vec::new());
            };
            if ask.parent_session_id.as_deref() != Some(&binding.native_session)
                || !crate::ask::ask_reminder_state_conn(c, ask_id)?
                    .is_some_and(|state| state.revision == revision)
            {
                return Ok(Vec::new());
            }
            let framing = crate::effects::ask_reminder_framing_key(&ask, revision);
            let mut stmt = c.prepare(
                "SELECT DISTINCT CASE WHEN json_type(a.wire_request_json,'$._core_media.fallback_reason')='text'
                    THEN a.send_id || '-text' ELSE a.send_id END
                 FROM inbox_item i JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
                 JOIN inbox_attempt_member m ON m.attempt_id=a.attempt_id AND m.item_id=i.item_id
                 JOIN agent h ON h.agent_id=i.target_id AND h.residence_epoch=a.residence_epoch
                 JOIN runner_head_binding b ON b.agent_id=h.agent_id
                 WHERE i.target_kind='head' AND i.target_id=?1
                   AND i.family IN ('ask_wake','parent_question_reminder')
                   AND i.state IN ('in_flight','landed','unconfirmed')
                   AND json_extract(i.source_json,'$.key')=?2
                    AND json_extract(i.source_json,'$.framing_key')=?3
                    AND a.adapter=?4 AND a.sending_at_ms<=?5 AND a.body_cleared=0
                    AND m.kept=1 AND m.classification='body'
                    AND ?9<>'' AND instr(json_extract(i.notice_json,'$.content.text'),?9)>0
                   AND h.terminal_reason IS NULL AND h.residence_state='live'
                   AND h.residence_harness=b.harness AND json_extract(h.residence_address_json,'$.session')=b.native_session
                   AND json_extract(a.address_json,'$.session')=b.native_session
                   AND json_extract(a.address_json,'$.runner_module')=b.runner_module
                   AND json_extract(a.address_json,'$.harness')=b.harness
                   AND b.native_session=?6 AND b.runner_module=?7 AND b.harness=?8
                   AND b.adopted_at_ms IS NOT NULL",
            )?;
            let sends = stmt.query_map(
                rusqlite::params![binding.agent_id, ask_id, framing, RUNNER_HEAD_ADAPTER,
                    call_at_ms, binding.native_session, binding.runner_module, binding.harness,
                    ask.question],
                |row| row.get(0),
            )?;
            sends.collect()
        })
    }

    /// The sends in `recovered` that still have no recorded call return.
    /// `recovered` holds the attempt IDs that boot recovery found, because a
    /// corrected clock can date a previous process's send after this start.
    pub fn inbox_runner_head_unreturned_attempts(
        &self,
        recovered: &[String],
    ) -> Result<Vec<InboxAttempt>, CoreStoreError> {
        #[cfg(any(test, feature = "test-support"))]
        super::read_metrics::record_row("runner_orphans");
        let recovered = serde_json::json!(recovered).to_string();
        self.with_inbox_reader("runner_orphans", |c| {
            let ids = c
                .prepare_cached(concat!(
                    "SELECT a.attempt_id",
                    runner_orphan_filter!(),
                    " ORDER BY a.created_at_ms,a.attempt_id"
                ))?
                .query_map(rusqlite::params![RUNNER_HEAD_ADAPTER, recovered], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            ids.iter()
                .map(|id| attempt::get_attempt(c, id).map(|a| a.expect("selected attempt exists")))
                .collect()
        })
    }

    pub fn inbox_runner_head_has_unreturned_attempts(
        &self,
        recovered: &[String],
    ) -> Result<bool, CoreStoreError> {
        #[cfg(any(test, feature = "test-support"))]
        super::read_metrics::record_row("runner_orphans_exists");
        let recovered = serde_json::json!(recovered).to_string();
        self.with_inbox_reader("runner_orphans_exists", |c| {
            c.prepare_cached(concat!(
                "SELECT EXISTS(SELECT 1",
                runner_orphan_filter!(),
                ")"
            ))?
            .query_row(rusqlite::params![RUNNER_HEAD_ADAPTER, recovered], |r| {
                r.get(0)
            })
        })
    }

    /// Reserve a retract for an all-peer queued bundle with a read member.
    /// The caller has confirmed that the runner still holds the queued send
    /// and retracts it using the submission id and send id.
    pub fn inbox_reserve_peer_read_retract(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if !self.with_read(|c| peer_read_retract_due(c, id, now))? {
            return Ok(false);
        }
        self.with_inbox_writer("reserve_peer_read_retract", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if !peer_read_retract_due(&tx, id, now)? {
                return Ok(false);
            }
            tx.execute(
                "UPDATE inbox_attempt SET peer_read_retract_after_ms=?2 WHERE attempt_id=?1",
                rusqlite::params![id, now.saturating_add(PEER_READ_RETRACT_INTERVAL_MS)],
            )?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn inbox_stop_peer_read_retract(&self, id: &str) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("stop_peer_read_retract", |c| {
            c.execute(
                "UPDATE inbox_attempt SET peer_read_retract_after_ms=NULL
                 WHERE attempt_id=?1 AND phase='sending' AND peer_read_retract_after_ms IS NOT NULL",
                [id],
            )?;
            Ok(())
        })
    }

    /// Return a retracted attempt's live members through the normal receipt
    /// path, then retire obsolete notices before another claim can see them.
    pub fn inbox_runner_head_retracted(&self, id: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("runner_head_retracted", |c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            if !attempt::get_attempt(&tx, id)?.is_some_and(|a| {
                a.adapter == RUNNER_HEAD_ADAPTER && a.phase == attempt::AttemptPhase::Sending
            }) {
                return Ok(());
            }
            return_retracted_tx(&tx, id, now)?;
            tx.commit_input()
        })
    }
}

pub(super) fn return_retracted_tx(
    tx: &Transaction<'_>,
    id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let owned = tx.prepare(
                "SELECT m.item_id
                 FROM inbox_attempt_member m JOIN inbox_item i USING (item_id)
                 WHERE m.attempt_id=?1 AND i.attempt_id=?1 AND i.state IN ('in_flight','unconfirmed') ORDER BY m.ordinal",
            )?
                .query_map([id], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
    attempt::receipt_tx(
        tx,
        id,
        &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
        now,
        "runner_retract",
    )?;
    for member in owned {
        let Some(item) = load_item(tx, &member)? else {
            continue;
        };
        if item.state != ItemState::Pending {
            continue;
        }
        if revocable_currentness(tx, &item)? == Some(false) {
            attempt::retire(tx, &item, "obsolete", now)?;
        } else if let Some(reason) = super::fold::settled_reason(tx, &item)? {
            attempt::retire(tx, &item, reason, now)?;
        }
    }
    Ok(())
}
