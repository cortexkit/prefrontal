use cortexkit_role_agent_inbox::{post::Attention, read::ItemState};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{claim, decode, encode, fold, load_item, InboxItem, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

mod metadata;
pub(super) use metadata::{get_head_send_attempt, get_receipt_attempt, ReceiptAttempt};
pub use metadata::{HeadSendAttempt, InboxSendMetadata};

/// How often a sending attempt's in-custody stamp may move; see
/// [`AlfonsoCoreStore::inbox_report_progress`].
pub const PROGRESS_STAMP_INTERVAL_MS: i64 = 30_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptPhase {
    Claimed,
    Ready,
    Sending,
    Settled,
    Abandoned,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboxAttempt {
    pub attempt_id: String,
    pub send_id: String,
    pub target: InboxTarget,
    pub trigger: super::ClaimTrigger,
    pub adapter: String,
    pub address: Value,
    pub residence_epoch: i64,
    pub delivery_mode: String,
    pub phase: AttemptPhase,
    pub bytes: Option<Vec<u8>>,
    pub bytes_hash: Option<String>,
    pub wire_request: Option<Value>,
    #[serde(default)]
    pub body_cleared: bool,
    pub created_at_ms: i64,
    pub sending_at_ms: Option<i64>,
    #[serde(default)]
    pub send_returned_at_ms: Option<i64>,
    #[serde(default)]
    pub runner_run_id: Option<String>,
    pub last_report_ms: Option<i64>,
}

pub(super) fn get_attempt(c: &Connection, id: &str) -> rusqlite::Result<Option<InboxAttempt>> {
    c.query_row(
        "SELECT * FROM inbox_attempt WHERE attempt_id=?1",
        [id],
        decode_attempt,
    )
    .optional()
}

fn decode_target(r: &Row<'_>) -> rusqlite::Result<InboxTarget> {
    let kind: String = r.get("target_kind")?;
    let target_id = r.get("target_id")?;
    Ok(if kind == "head" {
        InboxTarget::Head(target_id)
    } else {
        InboxTarget::Worker(target_id)
    })
}

fn decode_attempt(r: &Row<'_>) -> rusqlite::Result<InboxAttempt> {
    #[cfg(any(test, feature = "test-support"))]
    {
        super::read_metrics::record_row("attempt_full_row");
        super::read_metrics::record_body_columns(r, "attempt_id", &["bytes", "wire_request_json"]);
    }
    Ok(InboxAttempt {
        attempt_id: r.get("attempt_id")?,
        send_id: r.get("send_id")?,
        target: decode_target(r)?,
        trigger: decode(encode(&r.get::<_, String>("trigger")?)?)?,
        adapter: r.get("adapter")?,
        address: decode(r.get("address_json")?)?,
        residence_epoch: r.get("residence_epoch")?,
        delivery_mode: r.get("delivery_mode")?,
        phase: decode(encode(&r.get::<_, String>("phase")?)?)?,
        bytes: r.get("bytes")?,
        bytes_hash: r.get("bytes_hash")?,
        wire_request: r
            .get::<_, Option<String>>("wire_request_json")?
            .map(decode)
            .transpose()?,
        body_cleared: r.get("body_cleared")?,
        created_at_ms: r.get("created_at_ms")?,
        sending_at_ms: r.get("sending_at_ms")?,
        send_returned_at_ms: r.get("send_returned_at_ms")?,
        runner_run_id: r.get("runner_run_id")?,
        last_report_ms: r.get("last_report_ms")?,
    })
}

#[derive(Clone, Debug)]
pub struct RenderedMember {
    pub item_id: String,
    pub kept: bool,
    pub render_failed: bool,
    pub counted_only: bool,
}

#[derive(Clone, Debug)]
pub struct BytesCommit {
    pub attempt_id: String,
    pub members: Vec<RenderedMember>,
    pub bytes: Vec<u8>,
    pub bytes_hash: String,
    pub wire_request: Value,
    pub named_unconfirmed: Vec<String>,
    /// Members the scheduler's wake policy allows to ride but not to start a
    /// turn (quiet hours, cooldown). They never count as a `wake`, `follow_up`
    /// or `user_input` anchor, so bytes never commit on them alone.
    pub ride_only_ids: Vec<String>,
    pub now_ms: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum BytesReply {
    Ready,
    MembershipChanged(Vec<String>),
    Abandoned,
    Refused,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ReturnCause {
    Unblocked,
    /// Do not send the person's words again; notices can ride a later send.
    SpendingPlacementChanged,
    Busy {
        boot_id: String,
        activity_seq: i64,
    },
    Capability {
        residence_epoch: i64,
        capabilities: Value,
    },
    SessionMissing {
        residence_epoch: i64,
    },
    Backoff,
    /// Keep a proven-unsent delivery until the runner's account can admit it.
    RetryAt {
        retry_at_ms: i64,
    },
}

#[derive(Clone, Debug)]
pub enum ReceiptOutcome {
    Landed,
    Unsent(ReturnCause),
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FollowNewestSend {
    pub attempt_id: String,
    pub send_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FollowNewestReceipt {
    Landed,
    UnknownSend,
    Retracted,
    NotDelivered { retry_at_ms: Option<i64> },
    HostRefused,
    Closed,
}

fn follow_newest_sends(
    conn: &Connection,
    binding: &crate::runner_head::RunnerHeadBinding,
) -> rusqlite::Result<Vec<FollowNewestSend>> {
    conn.prepare_cached(
        "SELECT DISTINCT a.attempt_id,
                CASE WHEN json_type(a.wire_request_json,'$._core_media.fallback_reason')='text'
                     THEN a.send_id || '-text' ELSE a.send_id END
         FROM inbox_item i JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
         WHERE i.target_kind='head' AND i.target_id=?1 AND i.state IN ('in_flight','unconfirmed')
           AND a.adapter=?2 AND a.sending_at_ms IS NOT NULL
           AND json_extract(a.address_json,'$.harness')=?3
           AND json_extract(a.address_json,'$.runner_module')=?4
           AND json_extract(a.address_json,'$.session')=?5
         ORDER BY a.attempt_id",
    )?
    .query_map(
        params![
            binding.agent_id,
            super::RUNNER_HEAD_ADAPTER,
            binding.harness,
            binding.runner_module,
            binding.native_session
        ],
        |r| {
            Ok(FollowNewestSend {
                attempt_id: r.get(0)?,
                send_id: r.get(1)?,
            })
        },
    )?
    .collect()
}

impl AlfonsoCoreStore {
    pub fn inbox_follow_newest_sends(
        &self,
        binding: &crate::runner_head::RunnerHeadBinding,
    ) -> Result<Vec<FollowNewestSend>, CoreStoreError> {
        self.with_read(|conn| follow_newest_sends(conn, binding))
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

pub(crate) fn apply_follow_newest_receipts(
    tx: &Transaction<'_>,
    source: &crate::runner_head::RunnerHeadBinding,
    receipts: &[(FollowNewestSend, FollowNewestReceipt)],
    now: i64,
) -> rusqlite::Result<bool> {
    let active = follow_newest_sends(tx, source)?;
    if !active.iter().eq(receipts.iter().map(|(send, _)| send)) {
        return Ok(false);
    }
    for (send, receipt) in receipts {
        let id = &send.attempt_id;
        match receipt {
            FollowNewestReceipt::Landed => {
                receipt_tx(
                    tx,
                    id,
                    &ReceiptOutcome::Landed,
                    now,
                    "follow_newest_send_status",
                )?;
            }
            FollowNewestReceipt::UnknownSend => {
                receipt_tx(
                    tx,
                    id,
                    &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                    now,
                    "follow_newest_send_status",
                )?;
            }
            FollowNewestReceipt::Retracted => {
                super::runner_head_queue::return_retracted_tx(tx, id, now)?
            }
            FollowNewestReceipt::NotDelivered { retry_at_ms } => {
                let cause = retry_at_ms.map_or(ReturnCause::Backoff, |retry_at_ms| {
                    ReturnCause::RetryAt { retry_at_ms }
                });
                receipt_tx(
                    tx,
                    id,
                    &ReceiptOutcome::Unsent(cause),
                    now,
                    "follow_newest_send_status",
                )?;
                stamp_returned_with_outcome(tx, id, now);
            }
            FollowNewestReceipt::HostRefused => {
                use crate::user_notice::system::head_delivery_refusals::{self, RefusalScope};
                let code = "host_refused";
                if retire_refused_attempt_tx(tx, id, code, code, now, true)? > 0 {
                    head_delivery_refusals::refused(
                        tx,
                        &source.agent_id,
                        code,
                        None,
                        RefusalScope::Item,
                        now,
                        None,
                    )?;
                }
                stamp_returned_with_outcome(tx, id, now);
            }
            FollowNewestReceipt::Closed => final_unknown_send_tx(tx, id, now)?,
        }
    }
    Ok(true)
}

#[derive(Clone, Copy, Debug)]
pub enum AdoptionOutcome {
    Delivered,
    RetiredWithoutPresentation,
    Other,
}

/// How the current row of a legacy intent settles a room or flow item adopted from it.
pub(super) fn legacy_settlement(status: Option<&str>, error_code: Option<&str>) -> AdoptionOutcome {
    use AdoptionOutcome::{Delivered, Other, RetiredWithoutPresentation};
    match (status, error_code) {
        (Some("completed"), _) => Delivered,
        // The effect path gave up without knowing whether the host saw it.
        (Some("terminal"), Some("undelivered_reconcile_exhausted")) => Other,
        // Retired, refused or suppressed: never presented.
        (Some("superseded") | Some("terminal"), _) => RetiredWithoutPresentation,
        // Still owned by the effect path, or outcome unknown, or pruned.
        _ => Other,
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReceiptReport {
    pub changed_items: usize,
    pub stale_alarms: usize,
}

pub(super) fn settle_if_finished(tx: &Transaction<'_>, id: &str, now: i64) -> rusqlite::Result<()> {
    tx.execute("UPDATE inbox_attempt SET phase='settled',settled_at_ms=?2 WHERE attempt_id=?1 AND phase='sending'
        AND NOT EXISTS(SELECT 1 FROM inbox_item WHERE attempt_id=?1 AND state='in_flight')", params![id, now])?;
    Ok(())
}

fn stamp_returned(c: &Connection, id: &str, now: i64) -> rusqlite::Result<()> {
    // The attempt is marked sending before the call starts. A queue probe
    // must wait for the return stamp or it may look up an unrecorded send id.
    c.execute(
        "UPDATE inbox_attempt SET send_returned_at_ms=?2 WHERE attempt_id=?1 AND send_returned_at_ms IS NULL",
        params![id, now],
    )?;
    Ok(())
}

pub(super) fn stamp_returned_with_outcome(tx: &Transaction<'_>, id: &str, now: i64) {
    // The stamp must not commit without the outcome. If just the stamp fails,
    // a settled attempt still doesn't need queue follow-up.
    if let Err(error) = stamp_returned(tx, id, now) {
        tracing::error!(attempt_id = id, %error, "Delivery settled, but its send-returned stamp couldn't be written");
    }
}

pub(super) fn member_ids(c: &Connection, id: &str) -> rusqlite::Result<Vec<String>> {
    c.prepare("SELECT item_id FROM inbox_attempt_member WHERE attempt_id=?1 ORDER BY ordinal")?
        .query_map([id], |r| r.get(0))?
        .collect()
}

pub(crate) fn retire(
    tx: &Transaction<'_>,
    item: &InboxItem,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    if reason == "undeliverable" {
        tracing::error!(item_id=%item.item_id, "inbox item is undeliverable");
    }
    retire_quietly(tx, item, reason, now)
}

/// Close all undelivered inbox obligations inside the agent's terminal transition.
/// Replica decisions can arrive late, so the local release uses the time core applied the decision.
pub(crate) fn retire_agent_tx(
    tx: &Transaction<'_>,
    agent_id: &str,
    now: i64,
    release_recorded_at_ms: i64,
) -> rusqlite::Result<usize> {
    crate::released_here::record_terminal_release(tx, agent_id, release_recorded_at_ms)?;
    crate::runner_head_session_hold::forget(tx, agent_id)?;
    crate::ask::supervisor::escalate_all(tx, agent_id, release_recorded_at_ms)?;
    crate::runner_head::retire_scenario_route_conn(tx, agent_id, now)?;
    crate::head_reader::forget_head(tx, agent_id, "head_retired", now)?;
    crate::rooms::flow_wait::forget_delivery_evidence(tx, agent_id)?;
    super::head_catalog::retire_head(tx, agent_id, now)?;
    let resolution = "This Fonso was retired.";
    crate::user_notice::system::close_head_alerts(
        tx,
        agent_id,
        resolution,
        release_recorded_at_ms,
    )?;
    let ids = tx.prepare("SELECT item_id FROM inbox_item WHERE target_kind='head' AND target_id=?1 AND state IN ('pending','in_flight','unconfirmed')")?
        .query_map([agent_id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in &ids {
        if let Some(item) = load_item(tx, id)? {
            retire(tx, &item, "target_terminal", now)?;
        }
    }
    Ok(ids.len())
}

pub(crate) fn retire_probe_session_tx(
    tx: &Transaction<'_>,
    agent_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    super::head_catalog::retire_head(tx, agent_id, now)?;
    let ids = tx.prepare("SELECT item_id FROM inbox_item WHERE target_kind='head' AND target_id=?1 AND state IN ('pending','in_flight','unconfirmed')")?
        .query_map([agent_id], |row|row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ids {
        if let Some(item) = load_item(tx, &id)? {
            retire(tx, &item, "target_terminal", now)?;
        }
    }
    tx.execute("UPDATE inbox_attempt SET phase='abandoned',settled_at_ms=?2 WHERE target_kind='head' AND target_id=?1 AND phase IN ('claimed','ready','sending')",params![agent_id,now])?;
    Ok(())
}

/// [`retire`] without its error line, for a caller that writes its own, richer
/// one. The alarm row an undeliverable retirement records is still written.
pub(super) fn retire_quietly(
    tx: &Transaction<'_>,
    item: &InboxItem,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute("UPDATE inbox_item SET state='retired', retired_reason=?2, terminal_at_ms=?3 WHERE item_id=?1",
        params![item.item_id, reason, now])?;
    tx.execute(
        "DELETE FROM inbox_claim_block WHERE item_id=?1",
        [&item.item_id],
    )?;
    if reason == "undeliverable" {
        crate::awaited_work::delivery::undeliverable(tx, item, now)?;
        tx.execute("INSERT INTO inbox_alarm(attempt_id,item_id,kind,created_at_ms) VALUES(?1,?2,'undeliverable',?3)",
            params![item.attempt_id,item.item_id,now])?;
        if item.family == super::adopt_c::PEER_MESSAGE {
            crate::agent_registry::bounce_undeliverable_peer_item(tx, &item.item_id, now)?;
        }
    }
    if item.family == super::adopt_c::PEER_MESSAGE {
        crate::agent_registry::bounce_retired_received_item(tx, item, reason, now)?;
    }
    if let Some(attempt) = &item.attempt_id {
        if reason == "target_terminal" {
            // Free the room-post reservation without creating another notice for
            // posts outside its delivery snapshot: the target can no longer read them.
            fold::free_stale_snapshot(tx, item, attempt, now)?;
            settle_if_finished(tx, attempt, now)?;
        } else {
            fold::finish(
                tx,
                item,
                attempt,
                if reason == "undeliverable" {
                    "undeliverable"
                } else {
                    "free"
                },
                now,
            )?;
        }
    }
    Ok(())
}

pub const REFUSAL_RETRY_MS: i64 = 5_000;

/// Use the producer's retry time if it is still in the future.
pub(super) fn backoff_retry_at(now: i64, count: i64, retry_at: Option<i64>) -> i64 {
    let delay = (REFUSAL_RETRY_MS << count.saturating_sub(1).clamp(0, 6)).min(300_000);
    retry_at
        .filter(|at| *at > now)
        .unwrap_or_else(|| now.saturating_add(delay))
}

/// All proven-unsent paths use this guard; a replacement can already have landed.
pub(super) fn unsent(
    tx: &Transaction<'_>,
    item: &InboxItem,
    cause: &ReturnCause,
    now: i64,
) -> rusqlite::Result<()> {
    if super::read::read_satisfies_delivery(item) {
        // A read that lost the race to mark-sending must not be redelivered
        // after a receipt proves that the call did not land.
        return super::read::retire_read(tx, item, now);
    }
    if item.family == super::adopt_c::PEER_MESSAGE {
        if let Some(attempt) = &item.attempt_id {
            let seen = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_attempt_member
                 WHERE attempt_id=?1 AND item_id=?2 AND peer_read_at_ms IS NOT NULL)",
                params![attempt, item.item_id],
                |r| r.get::<_, bool>(0),
            )?;
            if seen {
                return retire_quietly(tx, item, "read_in_peer_inbox", now);
            }
        }
    }
    // A legacy unit can be imported after a native inbox edition on restart.
    // That native edition is newer even when its insert sequence is smaller.
    let replaced: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE principal=?1 AND delegated_source=?2
        AND target_kind=?3 AND target_id=?4 AND replace_key=?5
        AND (insert_seq>?6 OR (?7 AND item_id<>?8 AND legacy_effect_id IS NULL AND json_extract(source_json,'$.legacy_unit') IS NULL)))",
        params![
            item.principal,
            item.delegated_source,
            super::target_parts(&item.target).0,
            super::target_parts(&item.target).1,
            item.notice.replace_key,
            item.insert_seq,
            item.attempt_id.is_none() && (item.legacy_effect_id.is_some() || item.source["legacy_unit"].is_string()),
            item.item_id,
        ],
        |r| r.get(0),
    )?;
    if claim::terminal_for(tx, &item.target, &item.family)? {
        return retire(tx, item, "target_terminal", now);
    }
    if replaced {
        return retire(tx, item, "replaced", now);
    }
    if matches!(cause, ReturnCause::SpendingPlacementChanged) {
        let person = super::runner_delivery::carries_person_words(&item.family);
        tx.execute(
            "INSERT OR REPLACE INTO inbox_target_refusal(item_id,code,reason,permanent,created_at_ms)
             VALUES(?1,'spending_placement_changed','spending_placement_changed',?2,?3)",
            params![item.item_id, person, now],
        )?;
        if person {
            return retire_quietly(tx, item, "undeliverable", now);
        }
        // A refused notice must not start another head turn by itself, even after restart.
        tx.execute(
            "UPDATE inbox_item SET attention='ride',notice_json=json_set(notice_json,'$.attention','ride')
             WHERE item_id=?1 AND attention='wake'",
            [&item.item_id],
        )?;
    }
    tx.execute(
        "UPDATE inbox_item SET state='pending', attempt_id=NULL WHERE item_id=?1",
        [&item.item_id],
    )?;
    if let Some(attempt) = &item.attempt_id {
        fold::finish(tx, item, attempt, "free", now)?;
    }
    match cause {
        ReturnCause::Unblocked | ReturnCause::SpendingPlacementChanged => {
            tx.execute(
                "DELETE FROM inbox_claim_block WHERE item_id=?1",
                [&item.item_id],
            )?;
        }
        ReturnCause::Busy {
            boot_id,
            activity_seq,
        } => {
            tx.execute("INSERT OR REPLACE INTO inbox_claim_block(item_id,kind,boot_id,activity_seq,created_at_ms)
                VALUES(?1,'busy',?2,?3,?4)", params![item.item_id, boot_id, activity_seq, now])?;
        }
        ReturnCause::Capability {
            residence_epoch,
            capabilities,
        } => {
            tx.execute("INSERT OR REPLACE INTO inbox_claim_block(item_id,kind,residence_epoch,capabilities_json,created_at_ms)
                VALUES(?1,'capability',?2,?3,?4)", params![item.item_id, residence_epoch, encode(capabilities)?, now])?;
        }
        ReturnCause::SessionMissing { residence_epoch } => {
            tx.execute("INSERT OR REPLACE INTO inbox_claim_block(item_id,kind,residence_epoch,created_at_ms)
                VALUES(?1,'target_session_missing',?2,?3)", params![item.item_id, residence_epoch, now])?;
        }
        ReturnCause::Backoff | ReturnCause::RetryAt { .. } => {
            let count: i64 = tx.query_row("SELECT refusal_count FROM inbox_claim_block WHERE item_id=?1 AND kind='backoff'",
                [&item.item_id], |r| r.get(0)).optional()?.unwrap_or(0) + 1;
            let retry = backoff_retry_at(
                now,
                count,
                match cause {
                    ReturnCause::RetryAt { retry_at_ms } => Some(*retry_at_ms),
                    _ => None,
                },
            );
            tx.execute("INSERT OR REPLACE INTO inbox_claim_block(item_id,kind,retry_at_ms,refusal_count,created_at_ms)
                VALUES(?1,'backoff',?2,?3,?4)", params![item.item_id, retry, count, now])?;
        }
    }
    if item.family == super::account_continuation::FAMILY {
        if let InboxTarget::Head(agent) = &item.target {
            // A newer start could not withdraw this row while it was owned by
            // the attempt. Now that non-delivery is certain, recheck the proof.
            super::account_continuation::withdraw_superseded(tx, agent, now)?;
        }
    }
    Ok(())
}

pub(super) fn abandon(tx: &Transaction<'_>, id: &str, now: i64) -> rusqlite::Result<bool> {
    let changed = tx.execute(
        "UPDATE inbox_attempt SET phase='abandoned',settled_at_ms=?2
        WHERE attempt_id=?1 AND phase IN ('claimed','ready')",
        params![id, now],
    )?;
    if changed == 0 {
        return Ok(false);
    }
    super::head_catalog::abandon(tx, id, now)?;
    for item_id in member_ids(tx, id)? {
        let item = load_item(tx, &item_id)?.expect("attempt member exists");
        if item.state == ItemState::InFlight && item.attempt_id.as_deref() == Some(id) {
            unsent(tx, &item, &ReturnCause::Unblocked, now)?;
        }
    }
    super::follow_up::on_abandoned(tx, id, now)?;
    super::release::on_abandoned(tx, id, now)?;
    super::worker_catalog::unbind(tx, id, now)?;
    tx.execute(
        "UPDATE inbox_item SET notice_state='unnamed',notice_attempt_id=NULL
        WHERE notice_state='frozen' AND notice_attempt_id=?1",
        [id],
    )?;
    Ok(true)
}

/// Whether `item` may justify an attempt with `trigger`. An id in `ride_only`
/// counts as a `ride` item: it can join or anchor a ride, never start a turn.
pub(super) fn anchor(
    item: &InboxItem,
    trigger: super::ClaimTrigger,
    dnd: super::DndHold,
    ride_only: &[String],
) -> bool {
    use super::ClaimTrigger;
    let attention = if item.notice.attention == Attention::Wake && ride_only.contains(&item.item_id)
    {
        Attention::Ride
    } else {
        item.notice.attention
    };
    match trigger {
        ClaimTrigger::Wake | ClaimTrigger::FollowUp => attention == Attention::Wake,
        ClaimTrigger::Ride => attention != Attention::Silent,
        ClaimTrigger::UserInput => {
            if dnd.is_active() {
                item.passes_dnd(dnd)
            } else {
                attention != Attention::Silent
            }
        }
        ClaimTrigger::Release => true,
    }
}

pub(crate) const SEND_STARTED: &str = "a.sending_at_ms IS NOT NULL";

fn repeated_landing(c: &Connection, id: &str, outcome: &ReceiptOutcome) -> rusqlite::Result<bool> {
    if !matches!(outcome, ReceiptOutcome::Landed) {
        return Ok(false);
    }
    c.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM inbox_attempt a WHERE attempt_id=?1 AND {SEND_STARTED})
         AND EXISTS(SELECT 1 FROM inbox_attempt_member WHERE attempt_id=?1 AND kept=1)
         AND NOT EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i ON i.item_id=m.item_id
              WHERE m.attempt_id=?1 AND m.kept=1 AND (i.state!='landed' OR i.attempt_id IS NOT ?1))"),
        [id],
        |row| row.get(0),
    )
}

/// The body of [`AlfonsoCoreStore::inbox_receipt`], inside the caller's
/// transaction, so a caller that must read and decide in the same transaction
/// (the head adapter's intent-status mapping) applies the same receipt rules.
pub(super) fn receipt_tx(
    tx: &Transaction<'_>,
    id: &str,
    outcome: &ReceiptOutcome,
    now: i64,
    return_path: &str,
) -> rusqlite::Result<ReceiptReport> {
    receipt_tx_with_rpc(tx, id, outcome, now, return_path, "no_rpc_evidence")
}

fn receipt_tx_with_rpc(
    tx: &Transaction<'_>,
    id: &str,
    outcome: &ReceiptOutcome,
    now: i64,
    return_path: &str,
    rpc_outcome: &str,
) -> rusqlite::Result<ReceiptReport> {
    // Admission completion and queue-status probes can acknowledge the same send.
    // Recheck under the writer before alarms, notice updates or settlement hooks.
    if repeated_landing(tx, id, outcome)? {
        return Ok(ReceiptReport::default());
    }
    let mut report = ReceiptReport::default();
    let mut returned_items = 0;
    let mut resolved_worker_notice = false;
    let Some(attempt) = get_receipt_attempt(tx, id)? else {
        tx.execute(
            "INSERT INTO inbox_alarm(attempt_id,kind,created_at_ms) VALUES(?1,'stale_receipt',?2)",
            params![id, now],
        )?;
        return Ok(ReceiptReport {
            changed_items: 0,
            stale_alarms: 1,
        });
    };
    if matches!(outcome, ReceiptOutcome::Landed) && super::head_catalog::proven_refused(tx, id)? {
        return Ok(report);
    }
    if matches!(outcome, ReceiptOutcome::Landed) && attempt.sending_at_ms.is_some() {
        if let InboxTarget::Head(agent) = &attempt.target {
            crate::runner_head::switch_harness::record_landing(tx, agent, attempt.residence_epoch)?;
        }
    }
    let members = tx.prepare("SELECT item_id,kept,classification FROM inbox_attempt_member WHERE attempt_id=?1 ORDER BY ordinal")?
                .query_map([id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?, r.get::<_, Option<String>>(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
    for (item_id, kept, classification) in members {
        // Committing rendered bytes deliberately returns trimmed members to
        // pending before sending.
        // The adapter's receipt covers only kept members, not those deferrals.
        // A receipt for an attempt not yet marked sending is stale and must
        // still raise a stale-receipt alarm.
        if !kept && attempt.sending_at_ms.is_some() {
            continue;
        }
        let item = load_item(tx, &item_id)?.expect("attempt member exists");
        if kept
            && attempt.sending_at_ms.is_some()
            && matches!(outcome, ReceiptOutcome::Landed)
            && item.state == ItemState::Landed
            && item.attempt_id.as_deref() == Some(id)
        {
            continue;
        }
        let owned = item.attempt_id.as_deref() == Some(id)
            && matches!(item.state, ItemState::InFlight | ItemState::Unconfirmed);
        let stale = !owned || attempt.sending_at_ms.is_none() || !kept;
        if stale {
            tracing::error!(attempt_id = id, item_id, "stale inbox receipt");
            report.stale_alarms += 1;
            tx.execute("INSERT INTO inbox_alarm(attempt_id,item_id,kind,created_at_ms) VALUES(?1,?2,'stale_receipt',?3)", params![id, item_id, now])?;
        }
        if !kept || attempt.sending_at_ms.is_none() {
            continue;
        }
        match outcome {
            ReceiptOutcome::Landed => {
                let can_land = if owned {
                    true
                } else {
                    if item.state == ItemState::Pending {
                        true
                    } else if item.state == ItemState::InFlight {
                        match item
                            .attempt_id
                            .as_deref()
                            .map(|new_id| get_receipt_attempt(tx, new_id))
                            .transpose()?
                            .flatten()
                        {
                            Some(newer) => match newer.phase {
                                AttemptPhase::Claimed => {
                                    fold::free_stale_snapshot(tx, &item, &newer.attempt_id, now)?;
                                    true
                                }
                                AttemptPhase::Ready => {
                                    fold::free_stale_snapshot(tx, &item, &newer.attempt_id, now)?;
                                    // Settle this row first; abandoning the newer attempt could otherwise return the row to pending.
                                    tx.execute("UPDATE inbox_item SET state='landed',landing_kind=?2,terminal_at_ms=?3,attempt_id=?4 WHERE item_id=?1",
                                                    params![item_id, if classification.as_deref() == Some("counted_only") { "summary" } else { "body" }, now, id])?;
                                    abandon(tx, &newer.attempt_id, now)?;
                                    true
                                }
                                AttemptPhase::Sending
                                | AttemptPhase::Settled
                                | AttemptPhase::Abandoned => false,
                            },
                            None => false,
                        }
                    } else {
                        false
                    }
                };
                if !can_land {
                    continue;
                }
                tx.execute("UPDATE inbox_item SET state='landed',landing_kind=?2,terminal_at_ms=?3,attempt_id=?4,notice_state='named',notice_attempt_id=NULL
                            WHERE item_id=?1", params![item_id, if classification.as_deref() == Some("counted_only") { "summary" } else { "body" }, now, id])?;
                tx.execute("DELETE FROM inbox_claim_block WHERE item_id=?1", [&item_id])?;
                fold::finish(tx, &item, id, "delivered", now)?;
                if classification.as_deref() != Some("counted_only") {
                    super::adopt_b::settle_landed_conn(tx, &item_id, now)?;
                }
                if let InboxTarget::Head(agent) = &item.target {
                    if item.family == super::adopt_e::FLOW_DIGEST
                        && item.principal == super::adopt_e::FLOW_DIGEST_PRINCIPAL
                    {
                        crate::rooms::flow_wait::record_delivery_in_connection(
                            tx,
                            agent,
                            &item.delegated_source,
                            now,
                        )?;
                    }
                }
                super::adopt_c::settle_landed_conn(tx, &item_id, now)?;
                report.changed_items += 1;
            }
            ReceiptOutcome::Unsent(cause) => {
                // A definitive not-sent answer may resolve an unknown receipt.
                // Only the attempt that still owns the item can return it.
                let unconfirmed_worker_notice = attempt.adapter == "broca"
                    && matches!(attempt.target, InboxTarget::Worker(_))
                    && item.state == ItemState::Unconfirmed;
                if owned
                    && (item.state == ItemState::InFlight
                        || (attempt.adapter == super::RUNNER_HEAD_ADAPTER
                            && item.state == ItemState::Unconfirmed)
                        || unconfirmed_worker_notice)
                {
                    unsent(tx, &item, cause, now)?;
                    resolved_worker_notice |= unconfirmed_worker_notice;
                    if attempt.adapter == super::RUNNER_HEAD_ADAPTER
                        && load_item(tx, &item_id)?
                            .is_some_and(|item| item.state == ItemState::Pending)
                    {
                        returned_items += 1;
                    }
                    report.changed_items += 1;
                }
            }
            ReceiptOutcome::Unknown => {
                if owned && item.state == ItemState::InFlight {
                    tx.execute("UPDATE inbox_item SET state='unconfirmed',notice_state='unnamed' WHERE item_id=?1", [&item_id])?;
                    fold::finish(tx, &item, id, "unconfirmed", now)?;
                    report.changed_items += 1;
                }
            }
        }
    }
    if returned_items > 0 {
        // The items wait again, so a catalog hold that released this send must be
        // free to release their next one. This transaction does both: items
        // returned without freeing their hold could never be sent again.
        super::head_catalog::abandon(tx, id, now)?;
    }
    if matches!(outcome, ReceiptOutcome::Landed)
        && report.changed_items > 0
        && attempt.adapter == super::RUNNER_HEAD_ADAPTER
    {
        if let super::InboxTarget::Head(agent) = &attempt.target {
            crate::user_notice::system::head_delivery_refusals::landed(tx, agent, now)?;
        }
    }
    match outcome {
        ReceiptOutcome::Landed if attempt.sending_at_ms.is_some() => {
            tx.execute(
                "UPDATE inbox_item SET notice_state='named',notice_attempt_id=NULL WHERE item_id IN
                        (SELECT item_id FROM inbox_attempt_notice WHERE attempt_id=?1)",
                [id],
            )?;
        }
        ReceiptOutcome::Unsent(_) | ReceiptOutcome::Unknown => {
            tx.execute(
                "UPDATE inbox_item SET notice_state='unnamed',notice_attempt_id=NULL
                        WHERE notice_state='frozen' AND notice_attempt_id=?1",
                [id],
            )?;
        }
        ReceiptOutcome::Landed => {}
    }
    // A proven unsent notice can still own a provisional window after an
    // unknown receipt settled its attempt. A repeated receipt cannot drop that window.
    if matches!(outcome, ReceiptOutcome::Unsent(_))
        && (attempt.phase == AttemptPhase::Sending || resolved_worker_notice)
    {
        release_send_anchor(tx, &attempt, now)?;
    }
    super::follow_up::on_receipt(tx, &attempt, outcome, now)?;
    super::release::on_receipt(tx, &attempt, outcome, now)?;
    settle_if_finished(tx, id, now)?;
    if matches!(outcome, ReceiptOutcome::Unknown) && report.changed_items > 0 {
        tracing::warn!(attempt_id = id, send_id = %attempt.send_id, branch = return_path, rpc_outcome,
            "the runner's answer doesn't show whether this send reached the session; its messages stay unconfirmed until a later status check settles them");
    }
    if attempt.adapter == super::RUNNER_HEAD_ADAPTER && returned_items > 0 {
        tracing::warn!(
            attempt_id = id,
            send_id = %attempt.send_id,
            reply_state = "unsent",
            return_path,
            returned_items,
            "runner head send returned its items to pending; core sends them again in a new bundle"
        );
    }
    Ok(report)
}

/// Drop a worker send's provisional run window (`mason_send_anchors` in the
/// task's run state) once the send is proven not to have been admitted. The
/// window only lets the run that send starts be anchored to its task window, so
/// a refused send can never use it, and keeping it made a worker that was
/// refused send after send collect one entry per refusal. A worker that has no
/// such entry is left untouched.
fn release_send_anchor(c: &Connection, attempt: &ReceiptAttempt, now: i64) -> rusqlite::Result<()> {
    let InboxTarget::Worker(task_id) = &attempt.target else {
        return Ok(());
    };
    // Send ids are minted by the store; one that could not be quoted as a JSON
    // path key is left alone rather than guessed at.
    if attempt.send_id.contains(['"', '\\']) {
        return Ok(());
    }
    let previous = c
        .query_row(
            "SELECT background_task_id,substrate_run_json,substrate_run_archive_sha256
         FROM manager_task WHERE background_task_id=?1",
            [task_id],
            |r| {
                crate::payload_archive::task_column(
                    c,
                    r,
                    "substrate_run_json",
                    "substrate_run_archive_sha256",
                )
            },
        )
        .optional()?
        .flatten();
    let Some(mut value) = previous
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    else {
        return Ok(());
    };
    let removed = value
        .get_mut("mason_send_anchors")
        .and_then(Value::as_object_mut)
        .and_then(|anchors| anchors.remove(&attempt.send_id))
        .is_some();
    if removed {
        let first_send_confirmed =
            crate::task_run_observation::first_send_confirmation(Some(&value));
        let replacement =
            crate::task_run_observation::strip_retained(c, task_id, Some(value.to_string()))?;
        c.execute(
            "UPDATE manager_task SET substrate_run_json=?2,substrate_run_archive_sha256=NULL,
             substrate_run_scan_json=NULL,first_send_confirmed=?4,time_updated=MAX(time_updated,?3)
             WHERE background_task_id=?1",
            params![task_id, replacement, now, first_send_confirmed],
        )?;
        crate::task_run_observation::remember_structure(
            c,
            task_id,
            &crate::task_run_observation::structural_digest(replacement.as_deref()),
        )?;
    }
    Ok(())
}

pub(super) fn record_attempt_refusal(
    conn: &Connection,
    id: &str,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO inbox_target_refusal(item_id,reason,permanent,created_at_ms)
        SELECT i.item_id,?2,0,?3 FROM inbox_item i JOIN inbox_attempt_member m ON m.item_id=i.item_id
        WHERE m.attempt_id=?1 AND m.kept=1 AND i.attempt_id=?1 AND i.state IN ('in_flight','unconfirmed')
        ON CONFLICT(item_id) DO UPDATE SET reason=excluded.reason,created_at_ms=excluded.created_at_ms",
        params![id, reason, now])?;
    Ok(())
}

pub(super) fn final_unknown_send_tx(
    tx: &Transaction<'_>,
    id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT OR REPLACE INTO inbox_target_refusal(item_id,code,reason,permanent,created_at_ms)
         SELECT i.item_id,'outcome_unknown','outcome_unknown',0,?2
         FROM inbox_item i JOIN inbox_attempt_member m USING(item_id)
         WHERE m.attempt_id=?1 AND m.kept=1 AND i.attempt_id=?1
           AND i.state IN ('in_flight','unconfirmed')",
        params![id, now],
    )?;
    receipt_tx_with_rpc(
        tx,
        id,
        &ReceiptOutcome::Unknown,
        now,
        "runner_adapter",
        "outcome_unknown",
    )?;
    stamp_returned_with_outcome(tx, id, now);
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn inbox_record_attempt_refusal(
        &self,
        id: &str,
        reason: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("record_refusal", |c| {
            Ok(record_attempt_refusal(c, id, reason, now)?)
        })
    }

    /// Return a proven-unsent attempt to custody until its admission target is
    /// repaired. The refusal identity and the receipt commit together.
    pub fn inbox_block_target_refusal(
        &self,
        id: &str,
        code: &str,
        reason: &str,
        now: i64,
    ) -> Result<ReceiptReport, CoreStoreError> {
        self.with_inbox_writer("block_target_refusal", |c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let epoch = get_attempt(&tx, id)?.map(|attempt| attempt.residence_epoch);
            let members = tx.prepare("SELECT i.item_id FROM inbox_item i JOIN inbox_attempt_member m ON m.item_id=i.item_id
                JOIN inbox_attempt a ON a.attempt_id=m.attempt_id
                WHERE m.attempt_id=?1 AND m.kept=1 AND a.sending_at_ms IS NOT NULL
                AND i.attempt_id=?1 AND i.state IN ('in_flight','unconfirmed')")?
                .query_map([id], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let report = receipt_tx(
                &tx,
                id,
                &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                now,
                "target_refusal",
            )?;
            for item in members {
                tx.execute(
                    "INSERT OR REPLACE INTO inbox_target_refusal(item_id,code,reason,residence_epoch,created_at_ms)
                    SELECT item_id,?2,?3,?4,?5 FROM inbox_item WHERE item_id=?1 AND state='pending'",
                    params![item, code, reason, epoch, now],
                )?;
            }
            tx.commit_input()?;
            Ok(report)
        })
    }

    /// End a `sending` attempt that the runner refused for good: the worker's
    /// project root (its checkout) no longer exists, so the same send can never
    /// be admitted and backing off would retry it forever. Its in-flight kept
    /// items retire as `undeliverable` (each logs once and leaves an
    /// `inbox_alarm`), with `reason` kept as their refusal record. A follow-up
    /// launch also puts its task back to the terminal fields it had and records
    /// the failed-launch cutoff, as any proven-unsent launch does. Returns how
    /// many items retired.
    pub fn inbox_retire_attempt_undeliverable(
        &self,
        id: &str,
        code: &str,
        reason: &str,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_inbox_writer("retire_undeliverable", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let count = retire_attempt_undeliverable_tx(&tx, id, code, reason, now)?;
            tx.commit()?;
            Ok(count)
        })
    }
}

pub(super) fn retire_attempt_undeliverable_tx(
    tx: &Transaction<'_>,
    id: &str,
    code: &str,
    reason: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    retire_refused_attempt_tx(tx, id, code, reason, now, false)
}

fn retire_refused_attempt_tx(
    tx: &Transaction<'_>,
    id: &str,
    code: &str,
    reason: &str,
    now: i64,
    allow_settled: bool,
) -> rusqlite::Result<usize> {
    let Some(attempt) = get_receipt_attempt(tx, id)? else {
        return Ok(0);
    };
    if attempt.phase != AttemptPhase::Sending
        && !(allow_settled
            && attempt.phase == AttemptPhase::Settled
            && attempt.sending_at_ms.is_some())
    {
        return Ok(0);
    }
    super::follow_up::on_receipt(
        tx,
        &attempt,
        &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
        now,
    )?;
    release_send_anchor(tx, &attempt, now)?;
    let members = tx
                .prepare(
                    "SELECT i.item_id FROM inbox_item i JOIN inbox_attempt_member m ON m.item_id=i.item_id
                     WHERE m.attempt_id=?1 AND m.kept=1 AND i.attempt_id=?1 AND i.state IN ('in_flight','unconfirmed')",
                )?
                .query_map([id], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
    for item_id in &members {
        let item = load_item(tx, item_id)?.expect("attempt member exists");
        tracing::error!(
            attempt_id = id,
            item_id,
            reason,
            "inbox item is undeliverable: the runner refused its send for good"
        );
        retire_quietly(tx, &item, "undeliverable", now)?;
        tx.execute(
                    "INSERT OR REPLACE INTO inbox_target_refusal(item_id,code,reason,permanent,created_at_ms)
                     VALUES(?1,?2,?3,1,?4)",
                    params![item_id, code, reason, now],
                )?;
    }
    tx.execute(
        "UPDATE inbox_item SET notice_state='unnamed',notice_attempt_id=NULL
                 WHERE notice_state='frozen' AND notice_attempt_id=?1",
        [id],
    )?;
    settle_if_finished(tx, id, now)?;
    Ok(members.len())
}

impl AlfonsoCoreStore {
    /// How many items addressed to worker `task_id` retired as `undeliverable`
    /// at or after `since_ms`.
    pub fn inbox_worker_undeliverable_since(
        &self,
        task_id: &str,
        since_ms: i64,
    ) -> Result<i64, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM inbox_item WHERE target_kind='worker' AND target_id=?1
                 AND state='retired' AND retired_reason='undeliverable' AND terminal_at_ms>=?2",
                params![task_id, since_ms],
                |r| r.get(0),
            )
        })
    }

    /// A receipt has authority only over the immutable kept set that reached sending.
    pub fn inbox_receipt(
        &self,
        id: &str,
        outcome: &ReceiptOutcome,
        now: i64,
    ) -> Result<ReceiptReport, CoreStoreError> {
        self.inbox_receipt_with_rpc(id, outcome, now, "runner_adapter", "no_rpc_evidence")
    }

    pub fn inbox_receipt_with_rpc(
        &self,
        id: &str,
        outcome: &ReceiptOutcome,
        now: i64,
        branch: &str,
        rpc_outcome: &str,
    ) -> Result<ReceiptReport, CoreStoreError> {
        self.record_receipt(id, outcome, now, branch, rpc_outcome, false)
    }

    pub fn inbox_returned_send_receipt(
        &self,
        id: &str,
        outcome: &ReceiptOutcome,
        now: i64,
        evidence: Option<(&str, &str)>,
    ) -> Result<ReceiptReport, CoreStoreError> {
        let (branch, rpc_outcome) = evidence.unwrap_or(("runner_adapter", "no_rpc_evidence"));
        self.record_receipt(id, outcome, now, branch, rpc_outcome, true)
    }

    /// Keep delivery uncertain, but stop asking the runner once it has given its final answer.
    pub fn inbox_final_unknown_send(&self, id: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("final_unknown_send", |c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            final_unknown_send_tx(&tx, id, now)?;
            tx.commit_input()?;
            Ok(())
        })
    }

    pub fn inbox_send_is_final_unknown(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_item i JOIN inbox_target_refusal r USING(item_id)
                   WHERE i.attempt_id=?1 AND r.code='outcome_unknown')",
                [id],
                |row| row.get(0),
            )
        })
    }

    fn record_receipt(
        &self,
        id: &str,
        outcome: &ReceiptOutcome,
        now: i64,
        branch: &str,
        rpc_outcome: &str,
        returned: bool,
    ) -> Result<ReceiptReport, CoreStoreError> {
        // Most repeated receipts can avoid taking the writer at all. The
        // transaction repeats this check if the reader observed unfinished work.
        if self.with_read(|c| repeated_landing(c, id, outcome))? {
            return Ok(ReceiptReport::default());
        }
        self.with_inbox_writer("receipt", |c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            let report = receipt_tx_with_rpc(&tx, id, outcome, now, branch, rpc_outcome)?;
            if returned {
                stamp_returned_with_outcome(&tx, id, now);
            }
            tx.commit_input()?;
            Ok(report)
        })
    }

    /// Stamp that a sending attempt is still in the runner's custody. Returns
    /// whether the stamp moved.
    ///
    /// The stamp only feeds the silence and unconfirmed clocks, which run in
    /// minutes, so it moves at most once per [`PROGRESS_STAMP_INTERVAL_MS`].
    /// Every write to `inbox_attempt` wakes the inbox scheduler, and the woken
    /// pass checks the same queued send again: a stamp written on every check
    /// would wake the next pass at once and keep the scheduler committing in a loop.
    pub fn inbox_report_progress(&self, id: &str, now: i64) -> Result<bool, CoreStoreError> {
        let stale_before = now.saturating_sub(PROGRESS_STAMP_INTERVAL_MS);
        if !self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_attempt WHERE attempt_id=?1 AND phase='sending'
                     AND COALESCE(last_report_ms,sending_at_ms,created_at_ms)<=?2)",
                params![id, stale_before],
                |r| r.get::<_, bool>(0),
            )
        })? {
            return Ok(false);
        }
        self.with_inbox_writer("report_progress", |c| {
            Ok(c.execute(
                "UPDATE inbox_attempt SET last_report_ms=?2 WHERE attempt_id=?1 AND phase='sending'
                 AND COALESCE(last_report_ms,sending_at_ms,created_at_ms)<=?3",
                params![id, now, stale_before],
            )? != 0)
        })
    }

    pub fn inbox_mark_send_returned(&self, id: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_inbox_writer("send_returned", |c| stamp_returned(c, id, now))
    }

    /// Remember the run allocated to an idle-start send without replacing an earlier allocation.
    pub fn inbox_record_runner_run(&self, id: &str, run_id: &str) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("runner_run", |c| {
            Ok(c.execute(
                "UPDATE inbox_attempt SET runner_run_id=?2 WHERE attempt_id=?1 AND runner_run_id IS NULL",
                params![id, run_id],
            )? != 0)
        })
    }

    /// Legacy adoption is the only unconfirmed path permitted to return unsent.
    pub fn inbox_settle_adoption(
        &self,
        effect_id: &str,
        outcome: AdoptionOutcome,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|c| {
            if matches!(outcome, AdoptionOutcome::Other) { return Ok(0); }
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let ids = tx.prepare("SELECT item_id FROM inbox_item WHERE state='unconfirmed' AND attempt_id IS NULL
                AND (legacy_effect_id=?1 OR EXISTS(SELECT 1 FROM json_each(source_json,'$.legacy_effect_ids') member WHERE member.value=?1))")?
                .query_map([effect_id], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let mut changed=0;
            for id in &ids {
                let item = load_item(&tx, id)?.expect("adopted item exists");
                if matches!(outcome,AdoptionOutcome::RetiredWithoutPresentation)
                    && item.source["legacy_effect_ids"].as_array().is_some_and(|ids|ids.len()>1)
                    && !matches!(super::adopt_b::legacy_outcome(&tx,&item)?,AdoptionOutcome::RetiredWithoutPresentation) {continue;}
                if matches!(outcome, AdoptionOutcome::Delivered) {
                    tx.execute("UPDATE inbox_item SET state='landed',landing_kind='body',notice_state='named',terminal_at_ms=?2 WHERE item_id=?1", params![id, now])?;
                    super::adopt_b::settle_landed_conn(&tx, id, now)?;
                    super::adopt_c::settle_landed_conn(&tx, id, now)?;
                } else { unsent(&tx, &item, &ReturnCause::Unblocked, now)?; }
                changed+=1;
            }
            tx.commit_input()?;
            Ok(changed)
        })
    }

    pub fn inbox_retire_target(
        &self,
        target: &InboxTarget,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if !claim::target_terminal(&tx, target)? { return Ok(0); }
            let (kind, target_id) = super::target_parts(target);
            let ids = tx.prepare("SELECT item_id FROM inbox_item WHERE target_kind=?1 AND target_id=?2 AND state='pending'")?
                .query_map(params![kind, target_id], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            for id in &ids { retire(&tx, &load_item(&tx, id)?.expect("pending item exists"), "target_terminal", now)?; }
            tx.commit()?;
            Ok(ids.len())
        })
    }

    pub fn inbox_attempt(&self, id: &str) -> Result<Option<InboxAttempt>, CoreStoreError> {
        self.with_read(|c| get_attempt(c, id))
    }

    pub fn inbox_attempt_by_send_id(
        &self,
        send_id: &str,
    ) -> Result<Option<InboxAttempt>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached("SELECT * FROM inbox_attempt WHERE send_id=?1")?
                .query_row([send_id], decode_attempt)
                .optional()
        })
    }

    /// Sent attempts that may have admitted a run, including settled receipts, for
    /// repairing worker run history. The creation boundary excludes a delivery
    /// prepared for an earlier task window. A settled attempt none of whose kept
    /// items it still carries as landed or unconfirmed ended proven unsent (its
    /// items went back to pending or retired): it admitted nothing, so it is left
    /// out rather than read from the runner again on every repair pass.
    pub fn inbox_worker_sent_attempts_since(
        &self,
        task: &str,
        since: i64,
    ) -> Result<Vec<InboxAttempt>, CoreStoreError> {
        self.with_read(|c| {
            let ids = c.prepare("SELECT a.attempt_id FROM inbox_attempt a WHERE a.target_kind='worker' AND a.target_id=?1 AND a.adapter='broca'
                AND a.created_at_ms>=?2 AND a.sending_at_ms>=?2
                AND (a.phase<>'settled' OR EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i ON i.item_id=m.item_id
                    WHERE m.attempt_id=a.attempt_id AND m.kept=1 AND i.attempt_id=a.attempt_id
                    AND i.state IN ('landed','unconfirmed','in_flight')))
                ORDER BY a.created_at_ms,a.attempt_id")?
                .query_map(params![task, since], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            ids.iter().map(|id| get_attempt(c, id).map(|a| a.expect("selected attempt exists"))).collect()
        })
    }

    pub fn inbox_commit_bytes(&self, request: &BytesCommit) -> Result<BytesReply, CoreStoreError> {
        self.inbox_commit_bytes_with_wake(request, None)
    }

    /// Freeze optional canonical display bytes in the same transaction as the send payload.
    pub fn inbox_commit_bytes_with_wake(
        &self,
        request: &BytesCommit,
        wake: Option<&[u8]>,
    ) -> Result<BytesReply, CoreStoreError> {
        self.inbox_commit_bytes_requiring(request, wake, None)
    }

    pub fn inbox_commit_bytes_requiring(
        &self,
        request: &BytesCommit,
        wake: Option<&[u8]>,
        required_continuation: Option<&str>,
    ) -> Result<BytesReply, CoreStoreError> {
        self.with_inbox_writer("commit_bytes", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(attempt) = get_attempt(&tx, &request.attempt_id)? else { return Ok(BytesReply::Refused); };
            if attempt.body_cleared || attempt.phase != AttemptPhase::Claimed { return Ok(BytesReply::Refused); }
            let mut remaining = Vec::new();
            let mut changed = false;
            let mut lost_account_wake = false;
            let mut continuation = None;
            if let Some(id) = required_continuation {
                let kept_as_body = request.members.iter().any(|m| {
                    m.item_id == id && m.kept && !m.render_failed && !m.counted_only
                });
                if !kept_as_body || !account_member_owned(&tx, &attempt, id, &mut continuation)? {
                    abandon(&tx, &attempt.attempt_id, request.now_ms)?;
                    tx.commit()?;
                    return Ok(BytesReply::Abandoned);
                }
            }
            for id in member_ids(&tx, &attempt.attempt_id)? {
                let item = load_item(&tx, &id)?.expect("attempt member exists");
                let rendered = request.members.iter().find(|m| m.item_id == id);
                let kept = rendered.is_some_and(|m| m.kept);
                if item.state != ItemState::InFlight || item.attempt_id.as_deref() != Some(&attempt.attempt_id) {
                    changed |= kept;
                    continue;
                }
                if item.family == super::account_continuation::FAMILY
                    && !account_member_owned(&tx, &attempt, &id, &mut continuation)?
                {
                    unsent(&tx, &item, &ReturnCause::Unblocked, request.now_ms)?;
                    changed |= kept;
                    lost_account_wake |= item.notice.attention == Attention::Wake;
                } else if !claim::current(&tx, &item)? {
                    retire(&tx, &item, "obsolete", request.now_ms)?;
                    changed |= kept;
                } else if rendered.is_some_and(|m| m.render_failed) {
                    retire(&tx, &item, "undeliverable", request.now_ms)?;
                    changed |= kept;
                } else if !kept {
                    unsent(&tx, &item, &ReturnCause::Unblocked, request.now_ms)?;
                } else { remaining.push(item); }
            }
            let dnd = claim::dnd_hold(&tx, &attempt.target)?;
            if attempt.adapter == "opencode" && attempt.trigger == claim::ClaimTrigger::UserInput
                && (remaining.len() != 1 || !remaining[0].is_user_turn() || !request.named_unconfirmed.is_empty())
            {
                abandon(&tx, &attempt.attempt_id, request.now_ms)?;
                tx.commit()?;
                return Ok(BytesReply::Abandoned);
            }
            // A legacy release may have reserved items that can only join a
            // turn, with the continuation as its only wake. Do not let those
            // surviving items start a turn after the continuation is excluded.
            let release_lost_wake = lost_account_wake && attempt.trigger == claim::ClaimTrigger::Release
                && !remaining.iter().any(|item| item.notice.attention == Attention::Wake);
            if release_lost_wake || !remaining
                .iter()
                .any(|item| anchor(item, attempt.trigger, dnd, &request.ride_only_ids))
            {
                abandon(&tx, &attempt.attempt_id, request.now_ms)?;
                tx.commit()?;
                return Ok(BytesReply::Abandoned);
            }
            if changed {
                tx.commit()?;
                return Ok(BytesReply::MembershipChanged(remaining.into_iter().map(|i| i.item_id).collect()));
            }
            for item in remaining {
                let rendered = request.members.iter().find(|m| m.item_id == item.item_id).expect("kept member");
                tx.execute("UPDATE inbox_attempt_member SET kept=1,classification=?3 WHERE attempt_id=?1 AND item_id=?2",
                    params![attempt.attempt_id, item.item_id, if rendered.counted_only { "counted_only" } else { "body" }])?;
            }
            for id in &request.named_unconfirmed {
                let (kind, target) = super::target_parts(&attempt.target);
                let frozen = tx.execute("UPDATE inbox_item SET notice_state='frozen',notice_attempt_id=?2
                    WHERE item_id=?1 AND state='unconfirmed' AND notice_state='unnamed' AND target_kind=?3 AND target_id=?4",
                    params![id, attempt.attempt_id, kind, target])?;
                if frozen != 0 {
                    tx.execute("INSERT INTO inbox_attempt_notice(attempt_id,item_id) VALUES(?1,?2)", params![attempt.attempt_id, id])?;
                }
            }
            tx.execute("UPDATE inbox_attempt SET phase='ready',bytes=?2,bytes_hash=?3,wire_request_json=?4,wake_record=?5
                WHERE attempt_id=?1 AND phase='claimed'", params![attempt.attempt_id, request.bytes, request.bytes_hash, encode(&request.wire_request)?, wake])?;
            if attempt.adapter == super::RUNNER_HEAD_ADAPTER {
                super::head_catalog::save_actual_send(&tx, &attempt, &request.wire_request)?;
            }
            super::retention::prepare_attempt(&tx, &attempt.attempt_id, request.bytes.len(), encode(&request.wire_request)?.len())?;
            tx.commit()?;
            Ok(BytesReply::Ready)
        })
    }

    pub fn inbox_wake_record(&self, attempt_id: &str) -> Result<Option<Vec<u8>>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT wake_record FROM inbox_attempt WHERE attempt_id=?1 AND body_cleared=0",
                [attempt_id],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    pub fn inbox_peer_sender(
        &self,
        recipient: &str,
        message_id: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT COALESCE(
                    (SELECT sender_agent_id FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2),
                    (SELECT sender_agent_id FROM peer_messages WHERE recipient_agent_id=?1 AND id=?2))",
                params![recipient, message_id],
                |row| row.get(0),
            )
        })
    }

    /// The `sending` compare-and-set. For a head attempt whose stored wire
    /// request carries an effect route, the same transaction inserts its
    /// `prompt_session` effect intent; if that insert is refused the whole
    /// transaction rolls back and the attempt stays `ready`.
    /// Save upload ids before a send, or record that the model refused photos so
    /// recovery sends only the explaining text under the fallback's stable send id.
    pub fn inbox_save_runner_request(
        &self,
        id: &str,
        send_id: &str,
        request: &Value,
    ) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("runner_request", |conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let Some(attempt) = get_attempt(&tx, id)? else { return Ok(false); };
            if attempt.body_cleared || attempt.adapter != super::RUNNER_HEAD_ADAPTER || attempt.send_id != send_id {
                return Ok(false);
            }
            // Upload and text-fallback updates must not erase attribution that
            // was frozen at the first send boundary.
            let mut request = request.clone();
            if let Some(marks) = attempt.wire_request.as_ref().and_then(|request| request.get("_core_inbox_message_marks")).filter(|marks| !marks.is_null()) {
                request["_core_inbox_message_marks"] = marks.clone();
            }
            if let Some(projected) = attempt.wire_request.as_ref().and_then(|request| request.get("_core_catalog_rpc")) {
                request["_core_catalog_rpc"] = projected.clone();
            }
            let changed = tx.execute("UPDATE inbox_attempt SET wire_request_json=?3 WHERE attempt_id=?1 AND send_id=?2 AND phase='sending'",
                params![id,send_id,encode(&request)?])? == 1;
            if changed { super::head_catalog::save_actual_send(&tx, &attempt, &request)?; }
            tx.commit()?;
            Ok(changed)
        })
    }

    pub fn inbox_mark_sending(&self, id: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.inbox_start_sending(id, now, None)
            .map(|sent| sent.is_some())
    }

    /// Return the committed attempt to the dispatcher without a second store
    /// operation that could fail after the attempt leaves `ready`.
    pub fn inbox_start_sending(
        &self,
        id: &str,
        now: i64,
        checked: Option<&super::account_gate::AccountCheckSnapshot>,
    ) -> Result<Option<InboxAttempt>, CoreStoreError> {
        self.with_inbox_writer("mark_sending", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(mut attempt) = get_attempt(&tx, id)? else {
                return Ok(None);
            };
            if attempt.body_cleared || attempt.phase != AttemptPhase::Ready {
                return Ok(None);
            }
            if let InboxTarget::Head(agent) = &attempt.target {
                if crate::fonso_admission::wait(&tx, agent)?.is_some() {
                    return Ok(None);
                }
            } else if crate::replaced_computer::active(&tx)? {
                return Ok(None);
            }
            if !super::head_catalog::can_dispatch(&tx, &attempt, true, now, &self.head_availability)?
                || !super::worker_catalog::can_dispatch(&tx, &attempt, true, now)?
            {
                abandon(&tx, id, now)?;
                tx.commit()?;
                return Ok(None);
            }
            if let InboxTarget::Head(agent) = &attempt.target {
                if let Some(checked) = checked {
                    let still_applies = super::account_gate::load(&tx, agent)?.is_some_and(|wait| {
                        wait.matches_check(checked) && !wait.moving
                            && !wait.hard_refused && !wait.unposted && wait.snapshot.due_at() <= now
                    });
                    if !still_applies {
                        abandon(&tx, id, now)?;
                        tx.commit()?;
                        return Ok(None);
                    }
                }
                if crate::runner_head::switch_harness::switch_holds_inbox(&tx, agent)? {
                    abandon(&tx, id, now)?;
                    tx.commit()?;
                    return Ok(None);
                }
            }
            if !account_members_ready(&tx, &attempt)? {
                abandon(&tx, id, now)?;
                tx.commit()?;
                return Ok(None);
            }
            if matches!(attempt.target, InboxTarget::Head(_))
                && claim::target_terminal(&tx, &attempt.target)?
            {
                return Ok(None);
            }
            if !awaited_work_members_ready(&tx, &attempt)? {
                abandon(&tx, id, now)?;
                tx.commit()?;
                return Ok(None);
            }
            // A task can finish (or start another run) after the text was frozen.
            // Retire stale notices and return the other members to be rendered again.
            if retire_obsolete_ready_notices(&tx, id, now)? {
                abandon(&tx, id, now)?;
                tx.commit()?;
                return Ok(None);
            }
            if attempt.adapter == super::RUNNER_HEAD_ADAPTER
                && super::runner_head_queue::queued_members_current(&tx, id)? == Some(false)
            {
                abandon(&tx, id, now)?;
                tx.commit()?;
                return Ok(None);
            }
            if !super::adopt_f::reserve_attempt(&tx, id, now)? {
                abandon(&tx, id, now)?;
                tx.commit()?;
                return Ok(None);
            }
            // Sequence sends in the same writer transaction as the phase change.
            // A prepared attempt can become sendable after a later claim has sent.
            let anchor_seq = if matches!(attempt.target, InboxTarget::Worker(_))
                && attempt.adapter == "broca"
            {
                tx.query_row(
                    "UPDATE inbox_mason_anchor_sequence SET seq=seq+1 WHERE singleton=1 RETURNING seq",
                    [],
                    |row| row.get::<_, i64>(0),
                )?
            } else {
                0
            };
            let changed = tx.execute(
                "UPDATE inbox_attempt SET phase='sending',sending_at_ms=?2,last_report_ms=?2,mason_anchor_seq=?3
            WHERE attempt_id=?1 AND phase='ready'",
                params![id, now, anchor_seq],
            )? != 0;
            if !changed || !super::head_status::on_sending(&tx, &attempt, now)? {
                // Undo the reservations above, then abandon at once: left
                // `ready`, the items would wait for the 60-second sweep to
                // abandon the same attempt.
                tx.rollback()?;
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                abandon(&tx, id, now)?;
                tx.commit()?;
                return Ok(None);
            }
            tx.commit()?;
            attempt.phase = AttemptPhase::Sending;
            attempt.sending_at_ms = Some(now);
            attempt.last_report_ms = Some(now);
            Ok(Some(attempt))
        })
    }

    pub fn inbox_abandon(&self, id: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.with_inbox_writer("abandon", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let changed = abandon(&tx, id, now)?;
            tx.commit()?;
            Ok(changed)
        })
    }

    pub fn inbox_sweep_attempts(&self, now: i64) -> Result<usize, CoreStoreError> {
        // Runs on every scheduler pass and almost always finds nothing; check
        // with a read first so an idle pass never reserves the writer.
        let ids = self.with_read(|c| {
            c.prepare("SELECT attempt_id FROM inbox_attempt WHERE phase IN ('claimed','ready') AND created_at_ms<=?1")?
                .query_map([now.saturating_sub(60_000)], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let mut swept = 0;
        for id in ids {
            swept += usize::from(self.with_inbox_writer("sweep_attempts", |c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                // Mark-sending may have won since discovery. Never abandon a
                // sending attempt, and keep all members of an abandon atomic.
                if !get_attempt(&tx, &id)?.is_some_and(|a| {
                    matches!(a.phase, AttemptPhase::Claimed | AttemptPhase::Ready)
                        && a.created_at_ms <= now.saturating_sub(60_000)
                }) {
                    return Ok(false);
                }
                let changed = abandon(&tx, &id, now)?;
                tx.commit()?;
                Ok(changed)
            })?);
        }
        Ok(swept)
    }

    /// Startup abandons attempts still claimed or ready before scheduling resumes.
    /// Sending attempts go back to the adapter for recovery under the same wire identity.
    pub fn inbox_recover_attempts(&self, now: i64) -> Result<Vec<InboxAttempt>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            claim::expire_dnd(&tx, now)?;
            super::runner_head_refusals::release_scope_holds(&tx)?;
            let ids = tx.prepare("SELECT attempt_id FROM inbox_attempt WHERE phase IN ('claimed','ready')")?
                .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            for id in ids { abandon(&tx,&id,now)?; }
            let sending = tx.prepare("SELECT attempt_id FROM inbox_attempt i WHERE phase='sending'
                AND NOT (i.target_kind='head' AND EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=i.target_id AND a.terminal_reason IS NOT NULL))
                ORDER BY created_at_ms,attempt_id")?
                .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let attempts = sending.iter().map(|id| get_attempt(&tx,id).map(|a| a.expect("sending attempt exists"))).collect::<rusqlite::Result<Vec<_>>>()?;
            tx.commit()?;
            Ok(attempts)
        })
    }
}

fn account_member_owned(
    c: &Connection,
    attempt: &InboxAttempt,
    item: &str,
    evidence: &mut Option<super::account_continuation::AccountContinuations>,
) -> rusqlite::Result<bool> {
    let InboxTarget::Head(agent) = &attempt.target else {
        return Ok(false);
    };
    if evidence.is_none() {
        *evidence = Some(super::account_continuation::AccountContinuations::load(
            c, agent,
        )?);
    }
    Ok(evidence
        .as_ref()
        .is_some_and(|snapshot| snapshot.owned_for_send(item, &attempt.attempt_id)))
}

fn account_members_ready(c: &Connection, attempt: &InboxAttempt) -> rusqlite::Result<bool> {
    let mut stmt = c.prepare_cached(
        "SELECT m.item_id FROM inbox_attempt_member m
         JOIN inbox_item i USING (item_id) WHERE m.attempt_id=?1 AND m.kept=1 AND i.family=?2",
    )?;
    let mut rows = stmt.query(params![
        attempt.attempt_id,
        super::account_continuation::FAMILY
    ])?;
    let mut evidence = None;
    while let Some(row) = rows.next()? {
        if !account_member_owned(c, attempt, &row.get::<_, String>(0)?, &mut evidence)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn awaited_work_members_ready(conn: &Connection, attempt: &InboxAttempt) -> rusqlite::Result<bool> {
    use crate::awaited_work::delivery;
    let ids = conn
        .prepare_cached(
            "SELECT m.item_id FROM inbox_attempt_member m JOIN inbox_item i USING (item_id)
          WHERE m.attempt_id=?1 AND m.kept=1 AND i.family=?2",
        )?
        .query_map(
            params![attempt.attempt_id, delivery::AWAITED_WORK_RESULT],
            |r| r.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ids {
        if let Some(item) = load_item(conn, &id)? {
            if !delivery::can_send(conn, &item, &attempt.address)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(super) const READY_NOTICE_MEMBERS: &str = "SELECT m.item_id FROM inbox_attempt_member m
    JOIN inbox_item i USING (item_id)
    WHERE m.attempt_id=?1 AND m.kept=1 AND i.attempt_id=?1 AND i.state='in_flight' AND i.family IN (?2,?3)";

fn retire_obsolete_ready_notices(
    tx: &Transaction<'_>,
    id: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    let ids = tx
        .prepare_cached(READY_NOTICE_MEMBERS)?
        .query_map(
            params![
                id,
                super::adopt_a::WORKER_COMPLETION,
                crate::owned_execution_stall::FAMILY
            ],
            |r| r.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut retired = false;
    for id in ids {
        let item = load_item(tx, &id)?.expect("attempt member exists");
        let obsolete = if item.family == super::adopt_a::WORKER_COMPLETION {
            super::adopt_a::superseded_launch_refusal(tx, &item)?
        } else {
            !super::owned_stall::current(tx, &item)?
        };
        if obsolete {
            retire(tx, &item, "obsolete", now)?;
            retired = true;
        }
    }
    Ok(retired)
}
