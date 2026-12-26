//! Operational notices and their legacy upgrade. An effect already in host
//! custody remains owned by that effect; adoption never sends a second copy.

use super::adopt_a::{
    core_notice_key_sql, insert_for_resolved_session_tx, resolve_consult_notice_target_tx,
};
use super::*;
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};
use std::{
    collections::HashSet,
    sync::{Mutex, OnceLock},
};

// Separate the two key lookups so SQLite can seek each rather than walk the
// entire core sender history. Only matching rows participate in landing order.
const WORKTREE_OVERFLOW_NOTICE_LANDING_SQL: &str =
    "SELECT CASE WHEN state='landed' THEN COALESCE(terminal_at_ms, read_at_ms) END
       FROM (
           SELECT state, terminal_at_ms, read_at_ms FROM inbox_item WHERE principal='core'
              AND delegated_source='worker_completion' AND idempotency_key=?1
              AND (state!='retired' OR retired_reason IS NOT 'undeliverable')
           UNION ALL
           SELECT state, terminal_at_ms, read_at_ms FROM inbox_item WHERE principal='core'
             AND delegated_source='worktree_retention_notice' AND idempotency_key=?2
       )
      ORDER BY state='landed' DESC, COALESCE(terminal_at_ms, read_at_ms) LIMIT 1";

impl AlfonsoCoreStore {
    /// Outer `None` means neither notice can stand as proof or is still awaiting
    /// delivery; inner `None` means an item owns delivery but has not landed.
    /// A completion retired as undeliverable cannot stand in for the retention notice.
    pub fn worktree_overflow_notice_landing(
        &self,
        task_id: &str,
        run: i64,
        fallback_key: &str,
    ) -> Result<Option<Option<i64>>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                WORKTREE_OVERFLOW_NOTICE_LANDING_SQL,
                params![
                    format!("worker_completion:{task_id}:{run}"),
                    format!("worktree_retention_notice:{fallback_key}:run:{run}")
                ],
                |row| row.get(0),
            )
            .optional()
        })
    }
}

pub const GROUP_F_FAMILIES: &[&str] = &[
    "worker_stall_notice",
    "revival_notice",
    "launch_refusal_notice",
    "broca_worker_notice",
    "worker_finalize_nudge",
    "undelivered_notice_followup",
    "board_correction_nudge",
    "reasoning_stop_nudge",
    "worktree_retention_notice",
    "worktree_include_copy_notice",
    "spec_caller_notice",
];
pub const GROUP_F_TEMPLATES: &[&str] = &[
    "worker_stall_notice.stalled.v1",
    "revival_notice.failed.v1",
    "launch_refusal_notice.refused.v1",
    "broca_worker_notice.interrupted.v1",
    "worker_finalize_nudge.declare.v1",
    "undelivered_notice_followup.unconfirmed.v1",
    "board_correction_nudge.ask.v1",
    "reasoning_stop_nudge.continue.v1",
    "worktree_retention_notice.kept.v1",
    "worktree_include_copy_notice.failed.v1",
    "spec_caller_notice.notice.v1",
];

fn notice_tx(
    c: &Connection,
    family: &'static str,
    key: &str,
    task: Option<&str>,
    session: &str,
    payload: &Value,
) -> rusqlite::Result<CoreNotice> {
    let index = GROUP_F_FAMILIES
        .iter()
        .position(|f| *f == family)
        .expect("unknown operational notice family");
    let run: Option<i64> = match task {
        Some(task) => c.query_row("SELECT COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?1", [task], |r| r.get(0)).optional()?,
        None => None,
    };
    let progress: Value = match task {
        Some(task) => c
            .query_row(
                "SELECT progress_json FROM manager_task WHERE background_task_id=?1",
                [task],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or(Value::Null),
        None => Value::Null,
    };
    let armed_at = payload["armed_at_ms"].as_i64().or_else(|| {
        (family == "revival_notice")
            .then(|| key.rsplit('-').next().and_then(|s| s.parse::<i64>().ok()))
            .flatten()
    });
    let message = payload["message_id"].as_str().or_else(|| {
        task.and_then(|task| key.strip_prefix(&format!("undeclared-idle-finalize-{task}-")))
    });
    let campaign_snapshot=match payload["campaign_id"].as_str() {
        Some(campaign)=>c.query_row("SELECT phase,spec_rounds_used,terminal_outcome FROM campaign WHERE campaign_id=?1",[campaign],|r|Ok(json!({"phase":r.get::<_,String>(0)?,"revision":r.get::<_,i64>(1)?,"outcome":r.get::<_,Option<String>>(2)?}))).optional()?.unwrap_or(Value::Null),
        None=>Value::Null,
    };
    let stall_episode = if family == "worker_stall_notice" && key.starts_with("worker-stall-") {
        progress["stallWatch"]["verdict"].clone()
    } else {
        Value::Null
    };
    let replace_key = match family {
        "worker_stall_notice" => Some(format!("worker_stall:{}", task.unwrap_or(key))),
        "launch_refusal_notice" => Some(format!("launch_refusal:{}", task.unwrap_or(key))),
        "worker_finalize_nudge" => Some(format!("worker_finalize:{}", task.unwrap_or(key))),
        "board_correction_nudge" => Some(format!("board_correction:{session}")),
        "reasoning_stop_nudge" => Some(format!("reasoning_stop:{session}")),
        "spec_caller_notice" => payload["campaign_id"].as_str().map(|campaign| {
            let subject = payload["kind"].as_str().unwrap_or(key);
            // A notice of a kind that names one slice (an exhausted slice) is
            // replaced only by a newer notice about the same slice. Sharing one
            // key across the campaign would retire another slice's pending
            // notice unread.
            match payload["work_item_id"].as_str() {
                Some(slice) if payload["kind"].is_string() => {
                    format!("spec_caller:{campaign}:{subject}:{slice}")
                }
                _ => format!("spec_caller:{campaign}:{subject}"),
            }
        }),
        _ => None,
    };
    Ok(CoreNotice {
        family,
        idempotency_key: run.map_or_else(
            || format!("{family}:{key}"),
            |run| format!("{family}:{key}:run:{run}"),
        ),
        text: legacy_payload_text(&payload.to_string()),
        read_more: payload["title"]
            .as_str()
            .filter(|_| {
                family == "spec_caller_notice" && key.starts_with("notify-spec-review-model-wait-")
            })
            .map(str::to_owned)
            .or_else(|| payload["path"].as_str().map(|path| format!("read {path}")))
            .or_else(|| task.map(|id| format!("work show {id}")))
            .unwrap_or_else(|| {
                payload["campaign_id"]
                    .as_str()
                    .map(|id| format!("work show for campaign {id}"))
                    .unwrap_or_else(|| "inbox action read".into())
            }),
        source: json!({"key":key,"session_id":session,"task_id":task,"run":run,"group_f":true,"payload":payload,
            "armed_at_ms":armed_at,"message_id":message,"stall_episode":stall_episode,"campaign_snapshot":campaign_snapshot,
            "substrate_wait":payload.get("substrate_wait_source").filter(|source|source.is_object()).unwrap_or(&progress["substrateWait"]),"wake_policy":{"source_kind":"completion","source_key":task.unwrap_or("")}}),
        template: Some(GROUP_F_TEMPLATES[index]),
        slots: serde_json::Map::new(),
        replace_key,
        attention: if family == "worktree_include_copy_notice" {
            Attention::Ride
        } else {
            Attention::Wake
        },
    })
}

pub(crate) fn post_tx(
    tx: &Transaction<'_>,
    family: &'static str,
    key: &str,
    task: Option<&str>,
    session: &str,
    payload: &Value,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    post_with_origin_tx(tx, family, key, task, session, payload, None, now)
}

/// The identity of the notice about a failed campaign and its report.
pub fn spec_failure_notice_key(campaign_id: &str) -> String {
    format!("notify-consult-{campaign_id}")
}

/// Tell a campaign's owner, in the transaction that ends it, that it failed.
/// No inbox outcome stops the ending; refusals are counted as alarms.
pub(crate) fn post_spec_failure_notice_tx(
    tx: &Transaction<'_>,
    campaign_id: &str,
    notice: &prefrontal_core::campaign::SpecFailureNotice,
    now: i64,
) -> rusqlite::Result<()> {
    let key = spec_failure_notice_key(campaign_id);
    if adopted_spec_report_tx(tx, &key)?.is_none() {
        post_tx(
            tx,
            "spec_caller_notice",
            &key,
            None,
            &notice.caller_session,
            &notice.payload,
            now,
        )?;
    }
    Ok(())
}

/// Earlier campaign adoption already owns some spec report identities. Changing
/// the producer must not file a second item.
fn adopted_spec_report_tx(
    tx: &Transaction<'_>,
    key: &str,
) -> rusqlite::Result<Option<CoreNoticeOutcome>> {
    let owned: Option<String> = tx
        .query_row(
            "SELECT item_id FROM inbox_item WHERE legacy_effect_id=?1 AND family IN ('campaign_notice','consult_completion') ORDER BY insert_seq LIMIT 1",
            [key],
            |row| row.get(0),
        )
        .optional()?;
    owned
        .map(|item_id| {
            let item = load_item(tx, &item_id)?.expect("indexed legacy item exists");
            Ok(CoreNoticeOutcome::Inserted {
                item_id,
                target: item.target,
                excerpt: false,
            })
        })
        .transpose()
}

/// Record on the worker's slot prompt that the owner was told its send for `effect`
/// keeps being refused, so the queue stops asking for the notice. A prompt for a
/// different effect keeps its own flag.
fn mark_refusal_notified(
    tx: &Transaction<'_>,
    task: &str,
    effect: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute("UPDATE manager_task SET progress_json=json_set(progress_json,'$.slot_prompt.refusal_notified',json('true')),time_updated=?3,row_version=row_version+1 WHERE background_task_id=?1 AND json_extract(progress_json,'$.slot_prompt.effect_id')=?2",params![task,effect,now])?;
    Ok(())
}

fn existing_notice(c: &Connection, notice: &CoreNotice) -> rusqlite::Result<Option<InboxItem>> {
    let id: Option<String> = c
        .query_row(
            core_notice_key_sql!(
                notice.family,
                "SELECT item_id",
                " ORDER BY insert_seq LIMIT 1"
            ),
            params![notice.family, notice.idempotency_key],
            |row| row.get(0),
        )
        .optional()?;
    id.map(|id| load_item(c, &id))
        .transpose()
        .map(Option::flatten)
}

fn log_already_posted(key: &str) {
    static LOGGED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let first = prefrontal_core::held_memory::once("store.adopted_notice_log", &LOGGED)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(key.to_owned());
    if first {
        tracing::debug!(
            key,
            "parked Broca notice already belongs to the inbox; keeping the existing item"
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn notice_with_origin_tx(
    c: &Connection,
    family: &'static str,
    key: &str,
    task: Option<&str>,
    session: &str,
    payload: &Value,
    legacy_created: Option<i64>,
) -> rusqlite::Result<CoreNotice> {
    let mut notice = notice_tx(c, family, key, task, session, payload)?;
    if let Some(created) = legacy_created {
        notice.source["legacy_created_at_ms"] = json!(created);
        if notice.source["run"]
            .as_i64()
            .is_some_and(|run| created < run)
        {
            // An old task-only effect key must not consume a later run's
            // native idempotency key when the previous run is no longer stored.
            notice.idempotency_key = format!("{family}:legacy:{key}");
            notice.source["run"] = json!(-1);
        }
    }
    Ok(notice)
}

#[allow(clippy::too_many_arguments)]
fn post_with_origin_tx(
    tx: &Transaction<'_>,
    family: &'static str,
    key: &str,
    task: Option<&str>,
    session: &str,
    payload: &Value,
    legacy_created: Option<i64>,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    let mut notice =
        notice_with_origin_tx(tx, family, key, task, session, payload, legacy_created)?;
    // Reclaim or a retried launch can rediscover a problem with different
    // details. The first item for the notice's identity already owns delivery.
    if legacy_created.is_none()
        && matches!(
            family,
            "worktree_retention_notice" | "worktree_include_copy_notice"
        )
    {
        if let Some(item) = existing_notice(tx, &notice)? {
            return Ok(CoreNoticeOutcome::Inserted {
                item_id: item.item_id,
                target: item.target,
                excerpt: false,
            });
        }
    }
    // Boot adoption has no execution identity line. A parked-notice redrive
    // may add one, but the original item remains authoritative in every state,
    // even after its idempotency receipt has been pruned.
    if legacy_created.is_none()
        && family == "broca_worker_notice"
        && matches!(
            payload["broca_notice"].as_str(),
            Some("host_crash" | "fleet_interruption_limit")
        )
    {
        if let Some(item) = existing_notice(tx, &notice)? {
            log_already_posted(&notice.idempotency_key);
            return Ok(CoreNoticeOutcome::Inserted {
                item_id: item.item_id,
                target: item.target,
                excerpt: false,
            });
        }
    }
    // Producers may resume from a parked source after boot. A completed
    // historical effect is already a receipt, even if its payload was pruned.
    let delivered: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1 AND status='completed' AND (?2 IS NULL OR created_at>=COALESCE((SELECT COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?2),0)) UNION ALL SELECT 1 FROM effect_intent_tombstone WHERE effect_id=?1 AND status='completed' AND (?2 IS NULL OR settled_at>=COALESCE((SELECT COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?2),0)))",params![key,task],|r|r.get(0))?;
    if delivered {
        return Ok(CoreNoticeOutcome::Unresolved {
            reason: "legacy_already_delivered",
        });
    }
    // A correction belongs to its durable target, not the session that
    // happened to host that target when the producer observed the stop.
    if matches!(family, "board_correction_nudge" | "reasoning_stop_nudge") {
        if let Ok(target) = resolve_session_target_tx(tx, task, session)? {
            let (_, id) = target_parts(&target);
            let prefix = if family == "board_correction_nudge" {
                "board_correction"
            } else {
                "reasoning_stop"
            };
            notice.replace_key = Some(format!("{prefix}:{id}"));
        }
    }
    let custody:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1 AND (?2 IS NULL OR ?3=1 OR created_at>=COALESCE((SELECT COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?2),0)) AND (status IN ('sent_pending','outcome_unknown','waiting_on_run') OR (status='terminal' AND error_code='undelivered_reconcile_exhausted') OR (status='not_sent' AND (transport LIKE 'pi_%' OR owner_provider LIKE 'pi-plugin:%' OR host_queued_at IS NOT NULL))))",params![key,task,legacy_created.is_some()],|r|r.get(0))?;
    if family == "worker_finalize_nudge" {
        if let Some(task) = task {
            let target = InboxTarget::Worker(task.into());
            let outcome = if legacy_created.is_some()
                && (custody || super::claim::terminal_for(tx, &target, family)?)
            {
                super::adopt_a::insert_adopted_core_notice_tx(tx, &target, &notice, now)?
            } else {
                insert_core_notice_tx(tx, &target, &notice, now)?
            };
            return finish_post(tx, outcome, key, legacy_created.is_some(), custody, now);
        }
    }
    let target = match (family, payload["campaign_id"].as_str()) {
        ("spec_caller_notice", Some(campaign)) => {
            resolve_consult_notice_target_tx(tx, campaign, session)?
        }
        _ => resolve_session_target_tx(tx, task, session)?,
    };
    let outcome = if legacy_created.is_some() {
        match target {
            Ok(target) if custody || super::claim::terminal_for(tx, &target, family)? => {
                super::adopt_a::insert_adopted_core_notice_tx(tx, &target, &notice, now)?
            }
            Ok(target) => insert_core_notice_tx(tx, &target, &notice, now)?,
            Err(_) => insert_for_resolved_session_tx(tx, target, session, &notice, now)?,
        }
    } else {
        insert_for_resolved_session_tx(tx, target, session, &notice, now)?
    };
    finish_post(tx, outcome, key, legacy_created.is_some(), custody, now)
}

fn finish_post(
    tx: &Transaction<'_>,
    outcome: CoreNoticeOutcome,
    key: &str,
    legacy: bool,
    custody: bool,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    if let CoreNoticeOutcome::Inserted {
        item_id, target, ..
    } = &outcome
    {
        if custody {
            adoption_custody(tx, item_id, key)?;
        } else if legacy
            && super::claim::terminal_for(
                tx,
                target,
                load_item(tx, item_id)?
                    .as_ref()
                    .map(|item| item.family.as_str())
                    .unwrap_or(""),
            )?
        {
            let item = load_item(tx, item_id)?.expect("inserted item exists");
            attempt::retire(tx, &item, "target_terminal", now)?;
        }
    }
    Ok(outcome)
}

fn stall_key_current(progress: &Value, task: &str, key: &str) -> bool {
    let Some(parts) = key.strip_prefix(&format!("worker-stall-{task}-")) else {
        return true;
    };
    let live = &progress["stallWatch"]["verdict"];
    if live.is_null() {
        return true;
    }
    for part in parts.split('+') {
        let Some((identity, generation)) = part.rsplit_once('.') else {
            continue;
        };
        let (Some((tool, kind)), Ok(generation)) =
            (identity.rsplit_once(':'), generation.parse::<u64>())
        else {
            continue;
        };
        if !matches!(kind, "tool_call" | "no_progress") {
            continue;
        }
        if !live["kinds"]
            .as_array()
            .is_some_and(|kinds| kinds.iter().any(|value| value == kind))
        {
            return false;
        }
        if kind == "tool_call" && live["toolKey"] != tool {
            return false;
        }
        let full_key = format!("{task}:{identity}");
        let newer = progress["stallWatch"]["notices"]
            .as_array()
            .is_some_and(|notices| {
                notices.iter().any(|notice| {
                    notice["key"] == full_key && notice["count"].as_u64().unwrap_or(0) > generation
                })
            });
        if newer {
            return false;
        }
    }
    true
}

pub(super) fn current(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    if matches!(
        item.family.as_str(),
        "board_correction_nudge" | "reasoning_stop_nudge"
    ) {
        let newer_turn:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM inbox_claim_block WHERE item_id=?1 AND kind='busy' AND residence_epoch IS NOT NULL AND activity_seq>?2)",params![item.item_id,item.created_at_ms],|r|r.get(0))?;
        return Ok(!newer_turn);
    }
    if item.source["group_f"] != true {
        return Ok(true);
    }
    let task = item.source["task_id"].as_str();
    if item.family == "spec_caller_notice" {
        if !item.source["campaign_snapshot"].is_null() {
            let snapshot = &item.source["campaign_snapshot"];
            let same:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM campaign WHERE campaign_id=?1 AND phase=?2 AND spec_rounds_used=?3 AND terminal_outcome IS ?4)",params![item.source["payload"]["campaign_id"].as_str(),snapshot["phase"].as_str(),snapshot["revision"].as_i64(),snapshot["outcome"].as_str()],|r|r.get(0))?;
            if !same {
                return Ok(false);
            }
        }
        return crate::work_graph::operational_spec_notice_current(c, &item.source["payload"]);
    }
    if item.family == "undelivered_notice_followup" {
        if let Some(original) = item.source["key"]
            .as_str()
            .and_then(|key| key.strip_prefix("undelivered-notice-"))
        {
            let result = crate::delivery_currentness::delivery_recheck_conn(
                c,
                crate::delivery_currentness::RecheckTarget::Intent(original),
                crate::now_ms(),
                false,
            )?;
            return Ok(matches!(
                result,
                crate::delivery_currentness::DeliveryRecheck::Current
                    | crate::delivery_currentness::DeliveryRecheck::UnknownEffect
            ));
        }
    }
    let Some(task) = task else {
        return Ok(true);
    };
    let facts:Option<(String,String,Option<i64>,i64,Option<String>,Option<String>,Option<i64>)>=c.query_row("SELECT COALESCE(task_state,''),COALESCE(recovery_state,''),finalized_at,COALESCE(started_at,time_created),progress_json,worktree_json,worktree_reclaimed_at FROM manager_task WHERE background_task_id=?1",[task],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional()?;
    let Some((state, recovery, finalized, run, progress, worktree, reclaimed)) = facts else {
        return Ok(false);
    };
    if item.source["legacy_created_at_ms"]
        .as_i64()
        .is_some_and(|created| created < run)
    {
        return Ok(false);
    }
    if item.source["run"]
        .as_i64()
        .is_some_and(|expected| expected != run)
    {
        return Ok(false);
    }
    let progress: Value = progress
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or(Value::Null);
    let paused:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL)",[task],|r|r.get(0))?;
    let active = state == "running" && recovery != "terminal" && finalized.is_none() && !paused;
    match item.family.as_str() {
        "broca_worker_notice" => {
            let hold = &progress["hostCrashHold"];
            let notice_id = hold["noticeId"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    format!(
                        "host-crash-{task}-{}",
                        hold["runId"].as_str().unwrap_or("unknown")
                    )
                });
            let parked = state == "detached_running"
                && recovery == "detached"
                && finalized.is_none()
                && !paused
                && hold["runStartedAt"].as_i64() == Some(run)
                && item.source["key"] == notice_id
                && item.source["payload"]["broca_notice"]
                    == hold["noticeKind"].as_str().unwrap_or("host_crash");
            let running_or_finalizing = matches!(state.as_str(), "running" | "completing")
                && recovery != "terminal"
                && finalized.is_none()
                && !paused;
            Ok(parked || (running_or_finalizing && hold.is_null()))
        }
        "worker_stall_notice" => {
            let stored = &item.source["stall_episode"];
            let live = &progress["stallWatch"]["verdict"];
            Ok(active
                && !crate::AlfonsoCoreStore::worker_stall_activity_resumed(
                    &item.source["payload"],
                    &progress,
                    crate::task_run_heartbeat::model_content_at(c, task)?,
                    item.created_at_ms,
                )
                && stall_key_current(&progress, task, item.source["key"].as_str().unwrap_or(""))
                && (stored.is_null()
                    || (stored["toolKey"] == live["toolKey"]
                        && stored["since"] == live["since"]
                        && stored["kinds"] == live["kinds"]
                        && live["kinds"]
                            .as_array()
                            .is_some_and(|kinds| !kinds.is_empty())
                        && !matches!(
                            live["status"].as_str(),
                            Some("waiting_for_compile_slot" | "checking_build_slots")
                        ))))
        }
        "revival_notice" => Ok(active
            && item.source["armed_at_ms"] == progress["revivalGenerationCheck"]["armedAt"]
            && progress["revivalGenerationCheck"]["outcome"] == "delivered_but_no_generation"),
        "worker_finalize_nudge" => {
            let reservation = &progress["undeclaredIdleFinalize"];
            Ok(active
                && (reservation.is_null()
                    || ((reservation["lastMessageId"] == item.source["message_id"]
                        || (item.source["payload"]["legacy_message_id"].is_string()
                            && reservation["lastMessageId"]
                                == item.source["payload"]["legacy_message_id"]))
                        && reservation["nudgeCount"].as_i64().unwrap_or(0) > 0)))
        }
        "launch_refusal_notice" => {
            let key = item.source["key"].as_str().unwrap_or("");
            if key.starts_with("retry-preservation-failed-") {
                let newer:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM work_item_executions old JOIN work_item_executions newer ON newer.work_item_id=old.work_item_id WHERE old.background_task_id=?1 AND old.adoption_state IS NULL AND newer.adoption_state IS NULL AND (newer.created_at,newer.id)>(old.created_at,old.id))",[task],|r|r.get(0))?;
                return Ok(!newer);
            }
            if key.starts_with("slot-prompt-refused-") {
                let error: Option<String> = c.query_row(
                    "SELECT last_error FROM manager_task WHERE background_task_id=?1",
                    [task],
                    |r| r.get(0),
                )?;
                return Ok(error.as_deref()
                    == Some(legacy_payload_text(&item.source["payload"].to_string()).as_str()));
            }
            if let Some(effect) = key.strip_prefix("slot-prompt-retrying-") {
                return Ok(progress["slot_prompt"]["effect_id"] == effect
                    && progress["slot_prompt"]["refused_sends"]
                        .as_array()
                        .is_some_and(|sends| !sends.is_empty()));
            }
            if item.source["payload"].get("substrate_wait").is_some() {
                let waiting = &progress["substrateWait"];
                return Ok(!paused
                    && waiting["on"] == item.source["payload"]["substrate_wait"]
                    && waiting["since"] == item.source["substrate_wait"]["since"]
                    && waiting["runId"] == item.source["substrate_wait"]["runId"]);
            }
            Ok(true)
        }
        "worktree_retention_notice" => Ok(reclaimed.is_none() && worktree.is_some()),
        _ => Ok(true),
    }
}

/// A head can start a turn after bytes were frozen. Retire a now-stale
/// correction before the sending compare-and-set can authorize a wire call.
pub(super) fn reserve_attempt(tx: &Transaction<'_>, id: &str, now: i64) -> rusqlite::Result<bool> {
    for item_id in attempt::member_ids(tx, id)? {
        let Some(item) = load_item(tx, &item_id)? else {
            continue;
        };
        if matches!(
            item.family.as_str(),
            "board_correction_nudge" | "reasoning_stop_nudge"
        ) && !current(tx, &item)?
        {
            attempt::retire(tx, &item, "obsolete", now)?;
            return Ok(false);
        }
    }
    Ok(true)
}

/// Correction nudges (board and reasoning-stop) still waiting for a head that
/// has just started a new turn, which makes them obsolete. The `state IN (...)` term only
/// restates the OR below, but it lets SQLite seek the `inbox_item_due` index by
/// state. Without it the read visits every retained item of the head, landed
/// history included, on each transition into busy.
pub(crate) const PENDING_CORRECTION_NUDGES_SQL: &str = "SELECT item_id FROM inbox_item WHERE target_kind=?1 AND target_id=?2 AND state IN ('pending','in_flight') AND family IN ('board_correction_nudge','reasoning_stop_nudge') AND (state='pending' OR (state='in_flight' AND EXISTS(SELECT 1 FROM inbox_attempt a WHERE a.attempt_id=inbox_item.attempt_id AND a.phase IN ('claimed','ready'))))";

impl AlfonsoCoreStore {
    #[allow(clippy::too_many_arguments)]
    pub fn inbox_park_interrupted_worker(
        &self,
        task: &str,
        version: i64,
        progress: &str,
        error: &str,
        key: &str,
        session: &str,
        payload: &Value,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx=crate::board_generations::transaction_with_behavior(c,TransactionBehavior::Immediate)?;
            if tx.execute("UPDATE manager_task SET task_state='detached_running',status_snapshot='running',recovery_state='detached',last_error=?3,progress_json=?4,row_version=row_version+1,time_updated=?5 WHERE background_task_id=?1 AND row_version=?2 AND task_state='running'",params![task,version,error,progress,now])?==0 { return Ok(false); }
            post_tx(&tx,"broca_worker_notice",key,Some(task),session,payload,now)?;
            tx.commit_input()?;
            Ok(true)
        })
    }
    pub fn inbox_note_correction_turn(
        &self,
        target: &InboxTarget,
        boot: &str,
        sequence: i64,
        epoch: i64,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let (kind, id) = target_parts(target);
        let ids: Vec<String> = self.with_read(|c| {
            c.prepare(PENDING_CORRECTION_NUDGES_SQL)?
                .query_map(params![kind, id], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        self.inbox_note_head_busy(target, boot, sequence, epoch, &ids, now)
    }
    /// Whether an operational notice of `family` was already filed under `key`.
    /// Callers use it to skip expensive work for a notice that already went out.
    pub fn inbox_group_f_notice_exists(
        &self,
        family: &str,
        key: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE json_extract(source_json,'$.key')=?1 AND family=?2)",
                params![key, family],
                |r| r.get(0),
            )
            .map_err(Into::into)
        })
    }
    pub fn inbox_group_f_notice(
        &self,
        family: &'static str,
        key: &str,
        task: Option<&str>,
        session: &str,
        payload: &Value,
        now: i64,
    ) -> Result<CoreNoticeOutcome, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            if family=="spec_caller_notice" {
                if let Some(outcome)=adopted_spec_report_tx(&tx,key)? {
                    return Ok(outcome);
                }
            }
            if let (Some(task),Some(expected))=(task,payload["worker_run"].as_i64()) {
                let same:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1 AND COALESCE(started_at,time_created)=?2)",params![task,expected],|r|r.get(0))?;
                if !same { return Ok(CoreNoticeOutcome::Unresolved{reason:"source_obsolete"}); }
            }
            // The watch snapshot and its renotify ledger belong to the same
            // commit as the notice. Otherwise the next tool's notice could
            // retain the previous tool's currentness identity.
            if family=="worker_stall_notice" && payload["stall_watch"]["next"].is_object() {
                let Some(task)=task else { return Ok(CoreNoticeOutcome::Unresolved{reason:"source_obsolete"}); };
                let raw:Option<String>=tx.query_row("SELECT progress_json FROM manager_task WHERE background_task_id=?1",[task],|r|r.get(0)).optional()?.flatten();
                let mut progress:Value=raw.and_then(|raw|serde_json::from_str(&raw).ok()).filter(Value::is_object).unwrap_or_else(||json!({}));
                let current=&progress["stallWatch"];
                let expected=&payload["stall_watch"]["expected"];
                let next=&payload["stall_watch"]["next"];
                if current!=next {
                    if current["verdict"]!=expected["verdict"] || current["notices"].as_array().map(Vec::as_slice).unwrap_or(&[])!=expected["notices"].as_array().map(Vec::as_slice).unwrap_or(&[]) {
                        return Ok(CoreNoticeOutcome::Unresolved{reason:"source_obsolete"});
                    }
                    progress["stallWatch"]=next.clone();
                    let observed_at=next["verdict"]["observedAt"].as_i64().unwrap_or(now);
                    if tx.execute("UPDATE manager_task SET progress_json=?2,row_version=row_version+1,time_updated=?3 WHERE background_task_id=?1 AND task_state='running' AND NOT EXISTS(SELECT 1 FROM manager_task_pause WHERE background_task_id=?1 AND resumed_at IS NULL)",params![task,progress.to_string(),observed_at])?==0 {
                        return Ok(CoreNoticeOutcome::Unresolved{reason:"source_obsolete"});
                    }
                }
            }
            let existing:Option<String>=tx.query_row("SELECT item_id FROM inbox_item WHERE json_extract(source_json,'$.key')=?1 AND family=?2 AND (?3 IS NULL OR json_extract(source_json,'$.run')=(SELECT COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?3)) ORDER BY insert_seq DESC LIMIT 1",params![key,family,task],|r|r.get(0)).optional()?;
            if let Some(item_id)=existing {
                // A refused send is announced once per key. The worker's slot prompt can be
                // dropped and rebuilt while the send is still refused (the runner queues the
                // send, then refuses its admission run), and the rebuilt prompt starts with
                // `refusal_notified` false. Its retry carries a new send id, so posting again
                // would be refused as an idempotency conflict. Whatever state the first item
                // is in now, it already told the owner: record that and post nothing.
                if let ("launch_refusal_notice",Some(task),Some(effect))=(family,task,key.strip_prefix("slot-prompt-retrying-")) {
                    mark_refusal_notified(&tx,task,effect,now)?;
                    let item=load_item(&tx,&item_id)?.expect("indexed notice item exists");
                    tx.commit_input()?;
                    return Ok(CoreNoticeOutcome::Inserted{item_id,target:item.target,excerpt:false});
                }
                let outcome=post_tx(&tx,family,key,task,session,payload,now)?;
                tx.commit_input()?;
                return Ok(outcome);
            }
            if family=="worker_finalize_nudge" {
                if let (Some(task),Some(message),Some(maximum))=(task,payload["message_id"].as_str(),payload["max_nudges"].as_i64()) {
                    let changed=tx.execute("UPDATE manager_task SET progress_json=json_set(CASE WHEN json_valid(progress_json) THEN progress_json ELSE '{}' END,'$.undeclaredIdleFinalize.nudgeCount',COALESCE(json_extract(progress_json,'$.undeclaredIdleFinalize.nudgeCount'),0)+1,'$.undeclaredIdleFinalize.lastMessageId',?2,'$.undeclaredIdleFinalize.lastNudgedAt',?3),row_version=row_version+1,time_updated=?3 WHERE background_task_id=?1 AND task_state='running' AND COALESCE(json_extract(progress_json,'$.undeclaredIdleFinalize.nudgeCount'),0)<?4 AND json_extract(progress_json,'$.undeclaredIdleFinalize.lastMessageId') IS NOT ?2 AND (?5 IS NULL OR json_extract(progress_json,'$.undeclaredIdleFinalize.lastMessageId') IS NOT ?5)",params![task,message,now,maximum,payload["legacy_message_id"].as_str()])?;
                    if changed==0 { return Ok(CoreNoticeOutcome::Unresolved{reason:"rate_limited"}); }
                }
            }
            if family=="revival_notice" {
                if let (Some(task),Some(armed))=(task,payload["armed_at_ms"].as_i64()) {
                    tx.execute("UPDATE manager_task SET progress_json=json_set(progress_json,'$.revivalGenerationCheck.notified',json('true')),row_version=row_version+1,time_updated=?3 WHERE background_task_id=?1 AND json_extract(progress_json,'$.revivalGenerationCheck.armedAt')=?2",params![task,armed,now])?;
                }
            }
            if family == "board_correction_nudge" {
                tx.execute("INSERT OR IGNORE INTO board_enforcement_state(session_id,last_observed_idle) VALUES(?1,0)",[session])?;
                if tx.execute("UPDATE board_enforcement_state SET last_rung2_nudge_at=?2 WHERE session_id=?1 AND (last_rung2_nudge_at IS NULL OR ?2-last_rung2_nudge_at>=1800000)",params![session,now])? == 0 {
                    return Ok(CoreNoticeOutcome::Unresolved{reason:"rate_limited"});
                }
            }
            if family == "reasoning_stop_nudge" {
                if let (Some(message),Some(window),Some(maximum))=(payload["message_id"].as_str(),payload["rate_window_ms"].as_i64(),payload["rate_max"].as_i64()) {
                    tx.execute("DELETE FROM reasoning_stop_nudge_claim WHERE claimed_at<=?1",[now.saturating_sub(window)])?;
                    let limited:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM reasoning_stop_nudge_claim WHERE session_id=?1 AND message_id=?2) OR (SELECT count(*) FROM reasoning_stop_nudge_claim WHERE session_id=?1)>=?3",params![session,message,maximum],|r|r.get(0))?;
                    if limited { return Ok(CoreNoticeOutcome::Unresolved{reason:"rate_limited"}); }
                    tx.execute("INSERT INTO reasoning_stop_nudge_claim(session_id,message_id,claimed_at) VALUES(?1,?2,?3)",params![session,message,now])?;
                }
            }
            if family == "launch_refusal_notice" {
                if let Some(task)=task {
                    if key.starts_with("slot-prompt-refused-") {
                        tx.execute("UPDATE manager_task SET last_error=?2,time_updated=?3,row_version=row_version+1 WHERE background_task_id=?1",params![task,legacy_payload_text(&payload.to_string()),now])?;
                    }
                    if let Some(effect)=key.strip_prefix("slot-prompt-retrying-") {
                        mark_refusal_notified(&tx,task,effect,now)?;
                    }
                }
            }
            let result = post_tx(&tx,family,key,task,session,payload,now)?;
            tx.commit_input()?;
            Ok(result)
        })
    }
}

/// Only unfinished effects are candidates. Completed and pruned notices never
/// enter adoption, regardless of a target's read or acknowledgement cursor.
pub const GROUP_F_EFFECTS_SQL: &str = "SELECT e.effect_id,e.task_id,e.target_session,e.payload_json,e.status,e.effect_type,e.created_at
    FROM effect_intent e INDEXED BY effect_intent_group_f_open WHERE e.status IN ('not_sent','sent_pending','outcome_unknown','waiting_on_run')
      AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id=e.effect_id)
    ORDER BY e.created_at,e.effect_id";

fn effect_family(key: &str, payload: &Value) -> Option<&'static str> {
    if key.starts_with("worker-stall-") || payload.get("worker_stall").is_some() {
        Some("worker_stall_notice")
    } else if key.starts_with("revival-generation-") {
        Some("revival_notice")
    } else if [
        "retry-preservation-failed-",
        "slot-prompt-refused-",
        "slot-prompt-retrying-",
        "substrate-wait-",
    ]
    .iter()
    .any(|p| key.starts_with(p))
    {
        Some("launch_refusal_notice")
    } else if payload.get("broca_notice").is_some() {
        Some("broca_worker_notice")
    } else if key.starts_with("undeclared-idle-finalize-") {
        Some("worker_finalize_nudge")
    } else if key.starts_with("undelivered-notice-") {
        Some("undelivered_notice_followup")
    } else if key.starts_with("board-rung2-") {
        Some("board_correction_nudge")
    } else if key.starts_with("reasoning-stop-") {
        Some("reasoning_stop_nudge")
    } else if [
        "worktree-kept-",
        "worktree-head-mismatch-",
        "worktree-cancel-preservation-",
        "worktree-untracked-retained-",
        "worktree-preservation-exhausted-",
    ]
    .iter()
    .any(|p| key.starts_with(p))
    {
        Some("worktree_retention_notice")
    } else if key.starts_with("notify-spec-")
        || key.starts_with("notify-slice-exhausted-")
        || key.starts_with("notify-epic-failure-")
        || key.starts_with("notify-owner-loop-")
        || payload.get("campaign_id").is_some()
        || key.starts_with("notify-consult-")
    {
        Some("spec_caller_notice")
    } else {
        None
    }
}

fn already_adopted(c: &Connection, family: &str, key: &str) -> rusqlite::Result<bool> {
    c.query_row("SELECT EXISTS(SELECT 1 FROM inbox_item WHERE json_extract(source_json,'$.key')=?1 AND family=?2)",params![key,family],|r|r.get(0))
}

fn adoption_custody(tx: &Transaction<'_>, item: &str, effect: &str) -> rusqlite::Result<()> {
    tx.execute("UPDATE inbox_item SET state='unconfirmed',legacy_effect_id=?2,notice_state='unnamed' WHERE item_id=?1",params![item,effect])?;
    Ok(())
}

fn without_execution_identity<'a>(text: &'a str, task: Option<&str>) -> &'a str {
    let Some((first, body)) = text.split_once('\n') else {
        return text;
    };
    let Some(task) = task else { return text };
    if first == format!("Execution {task}")
        || (first.starts_with("Work ") && first.ends_with(&format!(" — execution {task}")))
    {
        body
    } else {
        text
    }
}

fn retire_legacy_conflict(
    tx: &Transaction<'_>,
    notice: &CoreNotice,
    effect: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    if notice.family != "broca_worker_notice" {
        return Ok(false);
    }
    let Some(item) = existing_notice(tx, notice)? else {
        return Ok(false);
    };
    let (mut wire, _) = adopt_a::bounded_notice(notice);
    wire.replace_key.clone_from(&notice.replace_key);
    wire.attention = notice.attention;
    let encoded = |value: &_| {
        serde_json::to_value(value)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
    };
    if encoded(&item.notice)? == encoded(&wire)? {
        return Ok(false);
    }
    // Superseding the legacy intent is the same handled marker used by the
    // other adoption families. Never attach it to or change the existing item.
    tx.execute("UPDATE effect_intent SET status='superseded',settled_at=?2,next_reconcile_at=NULL,terminal_reason='inbox_adopted' WHERE effect_id=?1", params![effect, now])?;
    let task = notice.source["task_id"].as_str();
    let existing_payload = &item.source["payload"];
    let text = legacy_payload_text(&existing_payload.to_string());
    let rendering_only = existing_payload["broca_notice"]
        == notice.source["payload"]["broca_notice"]
        && without_execution_identity(&text, task)
            == without_execution_identity(&notice.text, task);
    if rendering_only {
        log_already_posted(&notice.idempotency_key);
    } else {
        tracing::warn!(key = %notice.idempotency_key, effect, reason = "inbox_adopted", "legacy notice conflicts with an existing inbox item; retiring the legacy intent");
    }
    Ok(true)
}

impl AlfonsoCoreStore {
    /// Adopt operational legacy sources before the scheduler starts. Every
    /// write transaction contains at most 200 source units; a rerun is a no-op.
    pub fn inbox_adopt_group_f(&self, now: i64) -> Result<AdoptionReport, CoreStoreError> {
        let mut report = AdoptionReport::default();
        let effects: Vec<(
            String,
            Option<String>,
            Option<String>,
            String,
            String,
            String,
            i64,
        )> = self.with_conn(|c| {
            c.prepare(GROUP_F_EFFECTS_SQL)?
                .query_map([], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        for chunk in effects.chunks(200) {
            self.with_conn(|c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                for (key,task,session,raw,_status,effect_type,created_at) in chunk {
                    let is_prompt = matches!(effect_type.as_str(), "prompt_session");
                    if !is_prompt && effect_type != "notify_parent" { continue; }
                    let payload: Value = serde_json::from_str(raw).unwrap_or(Value::Null);
                    let Some(family) = effect_family(key,&payload) else { continue; };
                    if is_prompt != matches!(family,"worker_finalize_nudge"|"board_correction_nudge"|"reasoning_stop_nudge") { continue; }
                    if family == "spec_caller_notice" && !(key.starts_with("notify-spec-") || key.starts_with("notify-slice-") || key.starts_with("notify-epic-failure-") || key.starts_with("notify-owner-loop-")) {
                        let id=payload["campaign_id"].as_str().or(task.as_deref()).unwrap_or("");
                        let spec: bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1 AND consult_kind='spec')",[id],|r|r.get(0))?;
                        if !spec { continue; }
                    }
                    // Wake-fire effects are handled by the source-specific adoption paths.
                    let has_fires: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM wake_fire WHERE effect_id=?1)",[key],|r|r.get(0))?;
                    if has_fires { continue; }
                    if family == "broca_worker_notice" {
                        let notice = notice_with_origin_tx(&tx, family, key, task.as_deref(), session.as_deref().unwrap_or(""), &payload, Some(*created_at))?;
                        if retire_legacy_conflict(&tx, &notice, key, now)? {
                            report.retired += 1;
                            continue;
                        }
                    }
                    if already_adopted(&tx,family,key)? { continue; }
                    match post_with_origin_tx(&tx,family,key,task.as_deref(),session.as_deref().unwrap_or(""),&payload,Some(*created_at),now)? {
                        CoreNoticeOutcome::Inserted {item_id,..} => {
                            if load_item(&tx,&item_id)?.is_some_and(|item|item.state!=cortexkit_role_agent_inbox::read::ItemState::Unconfirmed) {
                                tx.execute("UPDATE effect_intent SET status='superseded',settled_at=?2,next_reconcile_at=NULL,terminal_reason='inbox_adopted' WHERE effect_id=?1",params![key,now])?;
                            } else { adoption_custody(&tx,&item_id,key)?; }
                            report.adopted += 1;
                        }
                        CoreNoticeOutcome::Unresolved {..} => report.unresolved += 1,
                        CoreNoticeOutcome::Refused {..} => {}
                    }
                }
                tx.commit()
            })?;
        }
        // A crash can leave the parked source committed before the old effect
        // was recorded. Its stable notice identity is the adoption unit too.
        let mut after = String::new();
        loop {
            let holds: Vec<(String, Option<String>, String)> = self.with_read(|c| {
                c.prepare(GROUP_F_HOLDS_SQL)?
                    .query_map([&after], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?;
            if holds.is_empty() {
                break;
            }
            after = holds.last().unwrap().0.clone();
            self.with_conn(|c| {
                let tx=Transaction::new_unchecked(c,TransactionBehavior::Immediate)?;
                for (task,session,raw) in &holds {
                    let hold:Value=serde_json::from_str(raw).unwrap_or(Value::Null);
                    let key=hold["noticeId"].as_str().map(str::to_owned).unwrap_or_else(||format!("host-crash-{task}-{}",hold["runId"].as_str().unwrap_or("unknown")));
                    if already_adopted(&tx,"broca_worker_notice",&key)? { continue; }
                    let payload=json!({"broca_notice":hold["noticeKind"].as_str().unwrap_or("host_crash"),"parts":[{"type":"text","text":format!("{} Evidence: {}.",hold["message"].as_str().unwrap_or("The worker is parked after a host interruption."),hold["evidence"].as_str().unwrap_or("host interruption"))}]});
                    if let CoreNoticeOutcome::Inserted{..}=post_tx(&tx,"broca_worker_notice",&key,Some(task),session.as_deref().unwrap_or(""),&payload,now)? { report.adopted+=1; }
                }
                tx.commit()
            })?;
        }
        Ok(report)
    }
}

pub const GROUP_F_HOLDS_SQL:&str="SELECT background_task_id,parent_session_id,json_extract(progress_json,'$.hostCrashHold') FROM manager_task INDEXED BY manager_task_group_f_hold WHERE task_state='detached_running' AND recovery_state='detached' AND finalized_at IS NULL AND json_valid(progress_json) AND json_type(progress_json,'$.hostCrashHold')='object' AND background_task_id>?1 ORDER BY background_task_id LIMIT 200";

#[cfg(test)]
#[path = "adopt_f_tests.rs"]
mod tests;
