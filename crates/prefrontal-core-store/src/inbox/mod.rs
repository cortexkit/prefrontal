//! Durable inbox admission. Callers supply authenticated route context, not
//! attribution parsed from a notice. Rendering and transport belong to
//! prefrontal-core-module, not the store.

pub mod account_continuation;
pub mod account_gate;
mod adopt_a;
pub(crate) mod adopt_b;
mod adopt_b_consent;
mod adopt_c;
pub(crate) mod adopt_d;
pub(crate) mod adopt_e;
pub(crate) mod adopt_f;
mod alarm_retention;
mod attempt;
pub(crate) use attempt::apply_follow_newest_receipts;
pub(crate) use attempt::SEND_STARTED;
pub use attempt::{FollowNewestReceipt, FollowNewestSend};
pub mod chat;
pub mod chat_direct;
mod chat_sleep;
pub(crate) mod claim;
pub(crate) mod delivery_retention;
pub(crate) mod peer_repair;
pub(crate) mod stale_user_asks;
pub(crate) use claim::move_as_text;
#[cfg(test)]
pub(crate) use claim::HEAD_RESIDENCE_SQL;
pub(crate) mod dnd;
pub mod flow_name;
pub(crate) mod fold;
mod follow_up;
mod head_activity;
pub mod head_catalog;
mod head_status;
pub(crate) mod item;
#[cfg(test)]
mod listing_tests;
pub(crate) mod mason_anchors;
pub mod move_wait;
mod read;
pub mod read_cache;
pub mod read_metrics;
pub(crate) mod receipt_retention;
mod release;
pub mod restart_cut;
pub(crate) mod retention;
mod room_backfill;
pub mod runner_delivery;
mod runner_head_queue;
mod runner_head_refusals;
pub mod safety_filter;
pub(crate) mod supply_changed;
pub(crate) use runner_head_refusals::release_spending_decline_on_start;
pub use runner_head_refusals::SPEND_LIMIT_DECLINED;
pub(crate) use runner_head_refusals::{refusal_model_sql, same_account_route_sql};
pub use supply_changed::{sign_in_refusal, FOLDER_NOT_APPROVED, PROJECT_FOLDER_CHANGING};
mod scan;
mod send_id;
mod stranded;
pub use stranded::StrandedSweep;
#[cfg(test)]
pub(crate) use stranded::CANDIDATES_SQL as STRANDED_CANDIDATES_SQL;
pub(crate) use stranded::{worker_item_ended_sql, worker_superseded_sql};
mod unconfirmed;
pub mod voice_call;
pub use unconfirmed::{UnconfirmedReconcile, UnconfirmedWorkerResultSend, UNCONFIRMED_BOUND_MS};
mod owned_stall;
pub mod worker_catalog;
mod worker_notice;
mod worker_wait;
pub use worker_notice::*;
pub use worker_wait::WorkerHeldItem;

pub const HEAD_TEAM_TRANSFER: &str = "head_team_transfer";

pub(crate) use adopt_a::reconcile_adopted_tx as reconcile_adopted_legacy_tx;
pub use adopt_a::{
    bounded_notice, campaign_notice, insert_core_notice_tx, legacy_payload_text,
    legacy_prompt_notice, resolve_session_target_tx, resolve_worker_parent_tx,
    worker_completion_source, AdoptionReport, CoreNotice, CoreNoticeOutcome, ParentUnresolved,
    WorkerCompletionNotice, CAMPAIGN_NOTICE, CAMPAIGN_NOTICE_TEMPLATE, CONSULT_COMPLETION,
    CONSULT_COMPLETION_TEMPLATE, WORKER_COMPLETION, WORKER_COMPLETION_TEMPLATE,
    WORKER_RUN_CURRENTNESS,
};
pub(crate) use adopt_a::{
    campaign_notice_matches_tx, consult_notice_status, insert_campaign_notice_tx,
    insert_consult_completion_tx, insert_core_notice_conn, insert_for_session_tx,
    insert_worker_completion_tx,
};
pub(crate) use adopt_b::record_permission_result_conn;
#[cfg(test)]
pub(crate) use adopt_b::record_user_message_conn;
pub use adopt_b::*;
pub(crate) use adopt_b::{
    record_ask_answer_conn, record_ask_resolution_conn, record_ask_wake_conn,
    record_clarification_conn,
};
pub use adopt_b_consent::CONSENT_OUTBOX_KEY;
pub use adopt_c::*;
pub(crate) use adopt_c::{
    insert_unit as insert_peer_unit, record_delivery_conn, record_peer_wake_reads,
};
pub use adopt_d::{
    GROUP_D_FAMILIES, ROOM_FIRE_GROUPS_SQL, ROOM_GROUP_FIRES_SQL, ROOM_LIFECYCLE,
    ROOM_OPEN_FOLDS_SQL, ROOM_PENDING_EXISTS_SQL, ROOM_POST, ROOM_RETIRE_DELIVERED_SQL,
};
pub use adopt_e::{
    EXTERNAL_EVENT, FLOW_DIGEST, FLOW_OWNER_NOTICE, FLOW_TEMPLATE_EXPIRY, GROUP_E_FAMILIES,
    SCHEDULE,
};
pub use adopt_f::{
    spec_failure_notice_key, GROUP_F_FAMILIES, GROUP_F_HOLDS_SQL, GROUP_F_TEMPLATES,
};
pub use peer_repair::PeerRepair;

pub(crate) use attempt::retire as retire_item_tx;
pub use attempt::*;
pub use claim::*;
pub(crate) use dnd::{establish_agent_move_hold, install_imported_move_hold};
pub(crate) use dnd::{move_hold_claims, move_hold_started_at};
pub use dnd::{
    DndChange, DndHold, DndInterval, DndLayer, DndLayerKey, DndRefusal, DndRestore, DndSetReply,
    MoveHoldClaim, MoveHoldOwner, PersonWroteReply, AGENT_DND_MAX_MS,
};
pub use fold::*;
pub(crate) use follow_up::apply_target_terminal_tx;
pub use follow_up::{
    FollowUpClaim, FollowUpCutoff, FollowUpPriorTerminal, FollowUpReply, FollowUpTarget,
    TargetTerminalCounts, FOLLOW_UP_LAUNCH_MODE,
};
pub use head_status::*;
pub use item::*;
pub(crate) use owned_stall::retire_pending_task_stalls;
pub use read::*;
pub use release::*;
pub(crate) use runner_head_queue::paused_queue_diagnostic_after_sql;
pub use runner_head_queue::{OverdueRunnerQueueOwner, RunnerHeadQueuedSend};
pub use scan::*;

use rusqlite::{Connection, OptionalExtension};
use serde::{de::DeserializeOwned, Serialize};

fn encode(value: &impl Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

fn decode<T: DeserializeOwned>(value: String) -> rusqlite::Result<T> {
    serde_json::from_str(&value).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
    })
}

impl crate::AlfonsoCoreStore {
    /// Name a scheduler read separately from other reads under the same pass.
    fn with_inbox_reader<T>(
        &self,
        step: &str,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, crate::CoreStoreError> {
        use prefrontal_core::write_ledger::{current_store_label, with_store_label};
        let parent = current_store_label().unwrap_or_else(|| "inbox_scheduler".into());
        with_store_label(format!("{parent}:{step}"), || self.with_read(f))
    }

    /// Preserve the caller's recovery/drain label while naming the inbox writer
    /// operation. The synchronous scope restores its parent even on an error.
    fn with_inbox_writer<T>(
        &self,
        step: &str,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, crate::CoreStoreError> {
        use prefrontal_core::write_ledger::{current_store_label, with_store_label};
        let parent = current_store_label().unwrap_or_else(|| "inbox".into());
        with_store_label(format!("{parent}:{step}"), || self.with_conn(f))
    }

    /// Scheduler reconciliation discovers settled legacy deliveries on a reader.
    /// Each selected item is judged again by its family's settlement transaction;
    /// adoption itself can still reconcile its whole cohort atomically.
    fn reconcile_adopted_items(
        &self,
        step: &str,
        families: &[&str],
        judge: fn(&str, Option<&str>, Option<&str>) -> AdoptionOutcome,
        settle: impl Fn(&rusqlite::Transaction<'_>, &str, i64) -> rusqlite::Result<usize>,
        now: i64,
    ) -> Result<usize, crate::CoreStoreError> {
        use rusqlite::OptionalExtension;
        let families = families
            .iter()
            .map(|f| format!("'{f}'"))
            .collect::<Vec<_>>()
            .join(",");
        let ids = self.with_inbox_reader(&format!("{step}:candidates"), |c| {
            let candidates = c
                .prepare(&format!(
                    "SELECT item_id FROM inbox_item
                WHERE state='unconfirmed' AND legacy_effect_id IS NOT NULL
                  AND attempt_id IS NULL AND family IN ({families}) ORDER BY insert_seq"
                ))?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut due = Vec::new();
            for id in candidates {
                let Some(item) = load_item(c, &id)? else {
                    continue;
                };
                let outcome = if adopt_b::GROUP_B_FAMILIES.contains(&item.family.as_str()) {
                    adopt_b::legacy_outcome(c, &item)?
                } else {
                    let row = c
                        .query_row(
                            "SELECT status,error_code FROM effect_intent WHERE effect_id=?1",
                            [&item.legacy_effect_id],
                            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
                        )
                        .optional()?;
                    judge(
                        &item.family,
                        row.as_ref().map(|r| r.0.as_str()),
                        row.as_ref().and_then(|r| r.1.as_deref()),
                    )
                };
                if !matches!(outcome, AdoptionOutcome::Other) {
                    due.push(id);
                }
            }
            Ok(due)
        })?;
        let mut changed = 0;
        for id in ids {
            changed += self.with_inbox_writer(step, |c| {
                let tx = crate::board_generations::transaction_with_behavior(
                    c,
                    rusqlite::TransactionBehavior::Immediate,
                )?;
                let changed = settle(&tx, &id, now)?;
                tx.commit_input()?;
                Ok(changed)
            })?;
        }
        Ok(changed)
    }
}

impl crate::AlfonsoCoreStore {
    /// The old effect can settle from its receipt, but it cannot send again
    /// once the cutover moved or retired the result.
    pub fn inbox_owns_legacy_effect(&self, effect_id: &str) -> Result<bool, crate::CoreStoreError> {
        if !effect_id.starts_with("sidekick-answer-") {
            return Ok(false);
        }
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE legacy_effect_id=?1 AND family=?2)
                     OR EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1 AND terminal_reason='awaited_work_cutover')",
                rusqlite::params![
                    effect_id,
                    crate::awaited_work::delivery::AWAITED_WORK_RESULT
                ],
                |r| r.get(0),
            )
        })
    }
}

fn target_parts(target: &InboxTarget) -> (&str, &str) {
    match target {
        InboxTarget::Head(id) => ("head", id),
        InboxTarget::Worker(id) => ("worker", id),
    }
}

pub(crate) use item::row_to_item;

pub(crate) fn load_item(conn: &Connection, id: &str) -> rusqlite::Result<Option<InboxItem>> {
    conn.prepare_cached("SELECT * FROM inbox_item WHERE item_id=?1")?
        .query_row([id], item::row_to_item)
        .optional()
}

pub(crate) fn retire_pending_notice_tx(
    tx: &rusqlite::Transaction<'_>,
    item_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some(item) = load_item(tx, item_id)? {
        if item.state == cortexkit_role_agent_inbox::read::ItemState::Pending {
            attempt::retire(tx, &item, "obsolete", now)?;
        }
    }
    Ok(())
}

/// Whether the scheduler would hold this item for do-not-disturb, using the
/// claim's target-layer rule. Move holds have no item exemptions.
#[cfg(test)]
pub(crate) fn held_by_dnd(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT target_kind,target_id,family,source_json,dnd_exempt FROM inbox_item WHERE item_id=?1",
        [id],
        |row| {
            let kind: String = row.get(0)?;
            let target = if kind == "head" {
                InboxTarget::Head(row.get(1)?)
            } else {
                InboxTarget::Worker(row.get(1)?)
            };
            let family: String = row.get(2)?;
            let source: serde_json::Value = decode(row.get(3)?)?;
            Ok(claim::move_hold_active(conn, &target)?
                || !item::passes_dnd(claim::dnd_hold(conn, &target)?, &family, &source, row.get(4)?))
        },
    )
}

/// Whether the self-diagnosis treats this item as held at `now`, using the
/// scheduler's target-layer rule but only for holds that are still standing:
/// an indefinite or still-future move hold (no item exemptions) or ordinary
/// do-not-disturb layer. An expired hold whose expiry write has not committed
/// yet still blocks delivery, but the stranded-items check counts it: that
/// hold should have ended. An inert pending continuation is also omitted from
/// self-diagnosis: waiting for new run evidence is not a delivery stall.
pub(crate) fn held_by_active_hold(conn: &Connection, id: &str, now: i64) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT target_kind,target_id,family,source_json,dnd_exempt,state FROM inbox_item WHERE item_id=?1",
        [id],
        |row| {
            let kind: String = row.get(0)?;
            let target = if kind == "head" {
                InboxTarget::Head(row.get(1)?)
            } else {
                InboxTarget::Worker(row.get(1)?)
            };
            let family: String = row.get(2)?;
            if family == account_continuation::FAMILY && row.get::<_, String>(5)? == "pending" {
                let InboxTarget::Head(agent) = &target else { return Ok(true) };
                if account_continuation::AccountContinuations::load(conn, agent)?.pending_claimable() != Some(id) {
                    return Ok(true);
                }
            }
            let source: serde_json::Value = decode(row.get(3)?)?;
            Ok(claim::move_hold_active_at(conn, &target, now)?
                || !item::passes_dnd(claim::dnd_hold_at(conn, &target, now)?, &family, &source, row.get(4)?))
        },
    )
}

pub(crate) fn head_move_hold_active(conn: &Connection, agent_id: String) -> rusqlite::Result<bool> {
    claim::move_hold_active(conn, &InboxTarget::Head(agent_id))
}

/// Whether the scheduler would hold this item for its worker's owner pause.
/// While a worker is paused, nothing addressed to it is delivered, and neither
/// is a head's wake or reminder about that worker's ask; all of it goes out
/// after resume. This mirrors the scheduler's pause readiness, and an
/// unreadable pause row holds, as it does there.
pub(crate) fn held_by_owner_pause(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_item i JOIN manager_task_pause p
            ON p.resumed_at IS NULL AND p.background_task_id = CASE
                WHEN i.target_kind='worker' THEN i.target_id
                WHEN i.family IN ('ask_wake','parent_question_reminder') THEN
                    (SELECT a.task_id FROM ask_requests a
                     WHERE a.request_id=json_extract(i.source_json,'$.key'))
            END
         WHERE i.item_id=?1)",
        [id],
        |row| row.get(0),
    )
}

/// The agent roles the inbox treats as heads: the targets it claims and
/// delivers to as heads, the agents DND layers cover, and the agents its read
/// tools serve. This is a delivery predicate, not an operator or move grant.
pub(crate) const HEAD_ROLE_SQL: &str =
    concat!("role IN ", crate::agent_registry::head_roles_sql!());
/// The inbox adapter for a head hosted by an llm-runner (see
/// [`crate::runner_head`]). Its residence reads as this adapter once core has
/// adopted the head's session on the runner.
pub const RUNNER_HEAD_ADAPTER: &str = "runner";
/// The delivery mode for a runner head: the runner's default queue.
pub const RUNNER_HEAD_QUEUE: &str = "queue";

// This cleanup needs both the inbox and agent identity schemas. It runs after
// agent migrations, not in the earlier inbox-only migration chain.

#[cfg(test)]
mod scheduler_scan_tests;

#[cfg(test)]
mod undelivered_index_tests;

#[cfg(test)]
mod claim_block_tests;

#[cfg(test)]
mod claim_read_tests;

#[cfg(test)]
mod scheduler_writer_tests;

#[cfg(test)]
mod move_hold_tests;

#[cfg(test)]
mod migration_tests {}
