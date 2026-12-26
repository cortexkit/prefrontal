//! The `effects` domain SQLite implementation over the shared `AlfonsoCoreStore`.
//! The module-side durable effect-intent log.

use prefrontal_core::effects::store::{
    EffectStore, EffectStoreError, EffectStoreResult, OrphanAbortGuard, RecordOutcome,
    SettleOutcome, UnsettledCriticalIntentRow, UnsettledIntentCounts,
};
use prefrontal_core::effects::types::{
    EffectIntent, EffectStatus, IntentOutcome, RecordIntentInput,
};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use rusqlite::{params, OptionalExtension, Row};
use serde_json::{json, Value};

use crate::AlfonsoCoreStore;

/// Grace before a freshly-recorded `sent_pending` intent becomes reconciler-due. Long enough
/// that a normal dispatch settles (clearing the due time) first, short enough that a stranded
/// row (crash between record and settle) recovers promptly. Exceeds the host call timeout.
pub(crate) const RECORD_INTENT_RECONCILE_GRACE_MS: i64 = 30_000;

/// How long a pruned row's tombstone answers "no longer retained". Long enough to cover
/// athena views and operator reads that look back over days, short enough that the
/// tombstone table stays a bounded tail of recent history.
pub const EFFECT_INTENT_TOMBSTONE_RETENTION_MS: i64 = 30 * 24 * 60 * 60_000;

/// SQL predicate (over an `effect_intent` row) for a wake that settled without delivery:
/// a `terminal` row of one of the wake effect types. The type list mirrors
/// `prefrontal_core::effects::WAKE_EFFECT_TYPES`; a unit test pins the two together.
pub const UNDELIVERED_WAKE_PREDICATE: &str =
    "(effect_type IN ('notify_parent','renudge_parent','prompt_session') AND status = 'terminal')";

/// Effect-id prefix of the follow-up wake that tells a session an earlier wake to it was not
/// delivered. Readers that ask about a subject's own wake skip these rows.
pub const UNDELIVERED_WAKE_NOTICE_PREFIX: &str = "undelivered-notice-";

/// Reason recorded when all questions named by a reminder are no longer outstanding.
pub const ASK_REMINDER_RESOLVED_REASON: &str = "ask_reminder_resolved";
/// Absolute acknowledgement/retry bound for Pi's plugin-owned next-turn queue.
pub const ASK_NEXT_TURN_HOLD_MS: i64 = 60_000;
pub const COMPLETION_RUN_SUPERSEDED_REASON: &str = "completion_run_superseded";
pub const COMPLETION_WORK_RESOLVED_REASON: &str = "completion_work_resolved";
pub const WORKER_STALL_OBSOLETE_REASON: &str = "worker_stall_obsolete";

impl AlfonsoCoreStore {
    /// Authoritative retention marker; provider JSON cannot forge this flag.
    pub fn effect_body_cleared(&self, effect_id: &str) -> EffectStoreResult<bool> {
        self.with_conn(|conn| effect_body_cleared_conn(conn, effect_id))
            .map_err(err)
    }

    /// Settle only stale, unheld notices belonging to hosts the runtime currently
    /// considers usable without rehoming. Zero attempts alone do not prove a
    /// stalled send: owner holds and Pi idle retries deliberately spend no attempts.
    /// Inbox custody and scheduled delivery/retry holds retain their own bounds.
    pub fn settle_expired_unattempted_parent_notices(
        &self,
        usable_owners: &[String],
        now: i64,
    ) -> EffectStoreResult<usize> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE effect_intent SET status='terminal',settled_at=?1,next_reconcile_at=NULL,
             terminal_reason='undelivered_reconcile_deadline_without_attempt',
             error_code='undelivered_reconcile_deadline_without_attempt'
             WHERE effect_type='notify_parent' AND status IN ('sent_pending','outcome_unknown')
               AND settled_at IS NULL AND reconcile_attempts=0 AND reconcile_deadline<=?1
               AND created_at<=?3 AND next_reconcile_at<=?3
               AND owner_provider IN (SELECT value FROM json_each(?2))
               AND owner_provider NOT LIKE 'pi-plugin:%' AND transport IS NOT 'pi_plugin'
               AND hold_reason IS NULL AND owner_held_since IS NULL AND owner_held_directory IS NULL
               AND host_queued_at IS NULL AND error_code IS NOT 'refused_precondition'
               AND json_valid(payload_json)
               AND COALESCE(json_extract(payload_json,'$.plugin_wait_for_idle'),0)=0
               AND COALESCE(json_extract(payload_json,'$.plugin_delivery_attempt'),0)=0
               AND json_type(payload_json,'$.plugin_turn_delivery') IS NULL
               AND COALESCE(json_extract(payload_json,'$.resolve_parent_ask_provider'),0)=0
               AND NOT EXISTS(SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id=effect_intent.effect_id)",
                params![now, json!(usable_owners).to_string(), now.saturating_sub(RECORD_INTENT_RECONCILE_GRACE_MS)],
            )
        })
        .map_err(err)
    }

    /// Completion evidence survives pruning the effect payload into a tombstone.
    pub fn completed_effect_settled_at(&self, effect_id: &str) -> Result<Option<i64>, String> {
        self.with_conn(|conn| conn.query_row(
            "SELECT MAX(settled_at) FROM (
                SELECT settled_at FROM effect_intent WHERE effect_id = ?1 AND status = 'completed'
                UNION ALL
                SELECT settled_at FROM effect_intent_tombstone WHERE effect_id = ?1 AND status = 'completed'
            )",
            [effect_id], |row| row.get(0),
        )).map_err(|error| error.to_string())
    }

    /// The exact first host request, retained independently of mutable intent metadata.
    /// New effects do not store frozen params; this reads snapshots written by earlier releases.
    pub fn host_effect_params(&self, effect_id: &str) -> Result<Option<String>, String> {
        self.with_conn(|conn| {
            if effect_body_cleared_conn(conn, effect_id)? {
                return Err(rusqlite::Error::InvalidParameterName(
                    crate::relay_record::RESULT_NO_LONGER_HELD.into(),
                ));
            }
            conn.query_row(
                "SELECT host_effect_params_json FROM effect_intent WHERE effect_id = ?1",
                [effect_id],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
        })
        .map_err(|error| error.to_string())
    }

    /// Dedupe only reminders naming this ask. A busy parent can hold a sibling's
    /// wake for minutes; that wake says nothing about a newly filed question.
    pub fn has_unsettled_ask_reminder(&self, request_id: &str) -> EffectStoreResult<bool> {
        self.with_conn(|conn| {
            conn.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM effect_intent
                     WHERE {UNSETTLED_ASK_REMINDER_PREDICATE}
                       AND COALESCE(json_extract(CASE WHEN json_valid(payload_json) THEN payload_json ELSE '{{}}' END, '$.plugin_turn_delivery.held'), 0) != 1
                       AND instr(payload_json, ?1) > 0
                       AND EXISTS (SELECT 1 FROM {ASK_REMINDER_ASKS_JSON} named
                         WHERE json_extract(named.value, '$.ask_id') = ?1))"
                ),
                [request_id],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    /// Acknowledge custody, not visibility. The deadline was stamped at handoff,
    /// so a busy plugin cannot renew it by repeating this acknowledgement.
    pub fn acknowledge_plugin_turn_hold(
        &self,
        effect_id: &str,
        now: i64,
    ) -> EffectStoreResult<bool> {
        self.with_conn(|conn| conn.execute(
            "UPDATE effect_intent SET status='outcome_unknown',settled_at=NULL,
             next_reconcile_at=COALESCE(json_extract(payload_json, '$.plugin_turn_delivery.deadline'), ?2),
             reconcile_deadline=COALESCE(json_extract(payload_json, '$.plugin_turn_delivery.deadline'), ?2),
             payload_json=json_set(payload_json, '$.plugin_turn_delivery.held', json('true'),
               '$.plugin_turn_delivery.deadline', COALESCE(json_extract(payload_json, '$.plugin_turn_delivery.deadline'), ?2))
             WHERE effect_id=?1 AND effect_type IN ('renudge_parent','notify_parent') AND json_valid(payload_json)
               AND status IN ('sent_pending','outcome_unknown')",
            params![effect_id, now.saturating_add(ASK_NEXT_TURN_HOLD_MS)],
        ).map(|changed| changed == 1)).map_err(err)
    }

    /// Silence notices are obsolete once actual activity contradicts their quiet window.
    /// Keep the cutoff anchored to the observation, so a queued notice cannot become
    /// valid again merely because the activity that disproved it has aged.
    pub fn worker_stall_activity_resumed(
        payload: &serde_json::Value,
        progress: &serde_json::Value,
        model_content: Option<i64>,
        now: i64,
    ) -> bool {
        let verdict = &payload["stall_watch"]["next"]["verdict"];
        let evidence = &verdict["evidence"];
        let live = &progress["stallWatch"]["verdict"]["evidence"];
        let no_progress = payload["worker_stall"]
            .as_array()
            .is_some_and(|kinds| kinds.iter().any(|kind| kind == "no_progress"));
        if !no_progress && evidence["modelSilence"].is_null() {
            return false;
        }
        let observed_at = verdict["observedAt"].as_i64().unwrap_or(now);
        let quiet_ms = payload["stall_watch"]["quiet_ms"]
            .as_i64()
            .filter(|ms| *ms > 0)
            .unwrap_or(2 * 3_600_000);
        let recent = |at: i64| at > 0 && observed_at.saturating_sub(at) < quiet_ms;
        [evidence, live].into_iter().any(|facts| {
            [
                "lastWorkerActivityAt",
                "lastStreamActivityAt",
                "toolStartedAt",
                "lastFileChangeAt",
            ]
            .into_iter()
            .filter_map(|key| facts[key].as_i64())
            .chain(facts["lastCommit"]["at"].as_i64())
            .any(recent)
        }) || [
            progress["lastMessageAt"].as_i64(),
            progress["lastToolAt"].as_i64(),
            progress["silentStall"]["lastGeneratedAt"].as_i64(),
            progress["revivalGenerationCheck"]["lastGeneratedAt"].as_i64(),
        ]
        .into_iter()
        .flatten()
        .chain(model_content)
        .any(recent)
    }

    /// A stall observation can wait for a parent long after its worker finishes.
    /// Read the notice and its current source together at handoff/replay, and retire
    /// obsolete notices without turning them into undelivered-wake alerts.
    pub fn recheck_worker_stall_notice(&self, effect_id: &str, now: i64) -> Result<bool, String> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let source: Option<(Option<String>, bool, String, Option<String>, Option<i64>, i64)> = tx.query_row(
                "SELECT e.task_id, COALESCE(t.task_state = 'running'
                    AND t.recovery_state != 'terminal' AND t.finalized_at IS NULL, 0),
                    e.payload_json, t.progress_json, COALESCE(t.started_at,t.time_created), e.created_at
                 FROM effect_intent e LEFT JOIN manager_task t ON t.background_task_id=e.task_id
                  WHERE e.effect_id=?1
                   AND (e.effect_id LIKE 'worker-stall-%'
                     OR (json_valid(e.payload_json)
                       AND json_type(e.payload_json, '$.worker_stall') IS NOT NULL))",
                [effect_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
            ).optional()?;
            let Some((task_id, eligible, payload, progress, run, created_at)) = source else { return Ok(true) };
            let payload: serde_json::Value = serde_json::from_str(&payload).unwrap_or_default();
            let progress: serde_json::Value = progress.and_then(|raw| serde_json::from_str(&raw).ok()).unwrap_or_default();
            let same_run = payload["worker_run"].as_i64().is_none_or(|expected| Some(expected) == run);
            let model_content = task_id.as_deref().map(|task| crate::task_run_heartbeat::model_content_at(&tx, task)).transpose()?.flatten();
            if eligible && same_run && !Self::worker_stall_activity_resumed(&payload, &progress, model_content, created_at) { return Ok(true) }
            // Completed receipts remain historical facts, but their body is not
            // eligible for replay. Clear queue stamps on everything still pending.
            let changed = tx.execute(
                "UPDATE effect_intent SET status='superseded',terminal_reason=?2,error_code=?2,
                 next_reconcile_at=NULL,host_queued_at=NULL,settled_at=COALESCE(settled_at,?3)
                 WHERE effect_id=?1 AND status NOT IN ('completed','superseded')",
                params![effect_id, WORKER_STALL_OBSOLETE_REASON, now],
            )?;
            tx.commit()?;
            if changed > 0 {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] stall watchdog: dropped stale notice {effect_id} source_task={} reason={WORKER_STALL_OBSOLETE_REASON} (source changed or activity resumed)",
                    task_id.as_deref().unwrap_or("missing"),
                );
            }
            Ok(false)
        }).map_err(|error| error.to_string())
    }

    /// A completion belongs to the run encoded in its stable finalization key,
    /// not to the latest run of a task that has since been resumed or prompted.
    /// Recheck at each handoff and replay; creation time is not the run anchor.
    pub fn recheck_completion_notice(&self, effect_id: &str, now: i64) -> Result<bool, String> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let crate::delivery_currentness::DeliveryRecheck::CompletionStale {
                run_superseded,
                warning,
            } = crate::delivery_currentness::delivery_recheck_conn(
                &tx,
                crate::delivery_currentness::RecheckTarget::Intent(effect_id),
                now,
                false,
            )?
            else {
                return Ok(true);
            };
            let reason = if run_superseded {
                COMPLETION_RUN_SUPERSEDED_REASON
            } else {
                COMPLETION_WORK_RESOLVED_REASON
            };
            if let Some(warning) = warning {
                let payload_json: String = tx.query_row(
                    "SELECT payload_json FROM effect_intent WHERE effect_id=?1",
                    [effect_id],
                    |row| row.get(0),
                )?;
                let mut payload: Value = serde_json::from_str(&payload_json).unwrap_or(json!({}));
                payload["parts"] = json!([{"type":"text", "text":warning.text}]);
                payload["completion_warning"] = json!(warning.warning);
                if let Some(object) = payload.as_object_mut() {
                    object.remove("composed_text");
                    object.remove("terminal_failure");
                }
                tx.execute(
                    "UPDATE effect_intent SET payload_json=?2 WHERE effect_id=?1",
                    params![effect_id, payload.to_string()],
                )?;
                tx.commit()?;
                return Ok(true);
            }
            // Preserve completed receipts as historical facts, but never replay
            // their stale body. Every other outcome is retired, including an
            // exhausted notice whose in-memory Pi delivery survived settlement.
            tx.execute(
                "UPDATE effect_intent SET status='superseded',terminal_reason=?2,error_code=?2,
                  next_reconcile_at=NULL,host_queued_at=NULL,settled_at=COALESCE(settled_at,?3)
                 WHERE effect_id=?1 AND status <> 'completed'",
                params![effect_id, reason, now],
            )?;
            tx.commit()?;
            Ok(false)
        })
        .map_err(|error| error.to_string())
    }
}

/// Structured warning content survives retirement of the completion obligation.
/// Unknown notice kinds are never passed through the completion fence at all.
pub(crate) fn completion_warning_text(payload_json: &str) -> Option<String> {
    let payload: Value = serde_json::from_str(payload_json).ok()?;
    if let Some(text) = payload
        .get("completion_warning")
        .or_else(|| payload.pointer("/terminal_failure/notice"))
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .map(str::to_string)
    {
        return Some(text);
    }
    // Legacy completion wakes had no warning field. Remove only their known
    // boilerplate; unrecognized extra lines may be warnings the head never saw.
    let text = payload
        .get("parts")?
        .as_array()?
        .iter()
        .filter_map(|part| part.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    let warning = text
        .lines()
        .filter(|line| {
            !line.trim().is_empty()
                && !matches!(
                    *line,
                    "<system-reminder>"
                        | "</system-reminder>"
                        | "The output was not captured."
                        | "Inspect the delivery with work(show)."
                )
                && !line.starts_with("Background task ")
                && !line.starts_with("Board: ")
                && !line.starts_with("No delivery was declared,")
        })
        .collect::<Vec<_>>()
        .join("\n");
    (!warning.is_empty()).then_some(warning)
}

/// SQL predicate over an `effect_intent` row: an ask reminder that has not settled yet. A
/// `not_sent` row with no settle time is one a lost Pi registration deferred for redrive, so
/// it is still on its way. The status test comes first as a plain `IN` list so the
/// statement seeks the status index instead of parsing every intent's payload.
const UNSETTLED_ASK_REMINDER_PREDICATE: &str = "status IN ('sent_pending','outcome_unknown','not_sent') \
    AND (status <> 'not_sent' OR settled_at IS NULL) \
    AND json_type(CASE WHEN json_valid(payload_json) THEN payload_json ELSE '{}' END, '$.ask_reminder') = 'object'";

/// The `ask_reminder.asks` array of a row's payload, readable by `json_each` even when the
/// payload is not valid JSON (it then reads as an empty object, so the row names no ask).
const ASK_REMINDER_ASKS_JSON: &str =
    "json_each(CASE WHEN json_valid(payload_json) THEN payload_json ELSE '{}' END, '$.ask_reminder.asks')";

/// The result of checking the durable reminder at its delivery boundary.
#[derive(Debug, Clone, PartialEq)]
pub enum AskReminderRecheck {
    NotAReminder,
    Pending(Value),
    /// The ask stays open and its intent stays unchanged until its worker resumes.
    OwnerPaused,
    /// Obsolete or already settled reminders must not be sent.
    Retired,
}

/// A live ask at the reminder hand-off. Rendering stays in the module, while the
/// store owns the atomic decision about whether this revision has been seen.
pub struct AskReminder {
    pub ask: prefrontal_core::ask::types::AskRequest,
    pub full: bool,
    pub age_ms: i64,
    pub deadline_warning: bool,
    pub full_notice: Option<String>,
}

/// Confirmed landing, not reminder release: preparing a host request can still
/// fail before any session receives it. All successful settlement paths call here.
fn record_head_delivery_conn(
    conn: &rusqlite::Connection,
    effect_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let (kind, payload, target): (String, String, Option<String>) = conn.query_row(
        "SELECT effect_type,payload_json,target_session FROM effect_intent WHERE effect_id=?1",
        [effect_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let payload: Value = serde_json::from_str(&payload).unwrap_or(Value::Null);
    if matches!(kind.as_str(), "renudge_parent" | "notify_parent") {
        if let Some(asks) = payload["ask_reminder"]["asks"].as_array() {
            for marker in asks {
                if let Some(id) = marker["ask_id"].as_str() {
                    conn.execute("UPDATE ask_requests SET parent_delivered_at=COALESCE(parent_delivered_at,?2)
                        WHERE request_id=?1 AND recipient_kind='parent_session' AND parent_session_id=?3", params![id,now,target])?;
                }
            }
        }
    }
    Ok(())
}

pub fn ask_reminder_framing_key(
    ask: &prefrontal_core::ask::types::AskRequest,
    revision: i64,
) -> String {
    ask_framing_key(
        revision,
        &ask.question,
        &ask.options,
        ask.default_decision.as_deref(),
    )
}

pub(crate) fn ask_framing_key(
    revision: i64,
    question: &str,
    options: &Option<Vec<prefrontal_core::ask::types::AskOption>>,
    default_decision: Option<&str>,
) -> String {
    let framing = serde_json::to_vec(&(revision, question, options, default_decision))
        .expect("ask decision framing serializes");
    blake3::hash(&framing).to_hex().to_string()
}

/// A reminder is relevant only while its ask is in the target session's outstanding list.
/// Owner-loop asks also depend on their campaign: an unanswered row can survive a refire.
/// A permission ask stops being relevant once its worker moved on: the cleared
/// `blocking` flag is the same signal that releases the worker's completion hold.
pub(crate) fn reminder_ask_pending_conn(
    conn: &rusqlite::Connection,
    request_id: &str,
    target_session: Option<&str>,
) -> rusqlite::Result<bool> {
    let outstanding: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id = ?1
           AND ((recipient_kind = 'user' AND asker_session_id = ?2)
             OR (recipient_kind = 'parent_session' AND parent_session_id = ?2))
           AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
           AND consumed_at IS NULL AND COALESCE(resolution, '') != 'dismissed'
           AND NOT (purpose = 'tool_permission' AND blocking = 0))",
        params![request_id, target_session],
        |row| row.get(0),
    )?;
    if !outstanding || !request_id.starts_with("owner-loop-") {
        return Ok(outstanding);
    }
    let Some(ask) = crate::ask::get_ask_conn(conn, request_id)? else {
        return Ok(false);
    };
    // Request IDs distinguish decision legs (including "-mint-r0"), not campaign
    // identity. Only the stored consult ID can establish that the campaign ended.
    // Legacy asks without that identity remain answerable and must keep reminding.
    let Some(campaign_id) = ask.task_id.as_deref().filter(|id| id.starts_with("ct_")) else {
        return Ok(true);
    };
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM campaign WHERE campaign_id = ?1
           AND phase NOT IN ('done', 'failed', 'superseded'))",
        [campaign_id],
        |row| row.get(0),
    )
}

/// Retire an unsettled reminder in the same transaction when none of its named questions
/// still awaits the reminder's target session. A permission ask escalated to the user remains
/// pending but no longer awaits its parent session. If another named question still awaits
/// that session, the reminder's pre-delivery check filters out only the resolved questions.
/// Returns the number of reminders retired.
pub(crate) fn retire_ask_reminders_for_resolved_ask_conn(
    conn: &rusqlite::Connection,
    request_id: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    conn.execute(RETIRE_RESOLVED_ASK_ITEMS_SQL, params![request_id, now])?;
    conn.execute(
        &retire_resolved_ask_reminders_sql(),
        params![request_id, now, ASK_REMINDER_RESOLVED_REASON],
    )
}

/// Retire pending reminders for an ask that closed or changed audiences.
pub(crate) const RETIRE_RESOLVED_ASK_ITEMS_SQL: &str = "UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?2
        WHERE state='pending' AND family IN ('ask_wake','parent_question_reminder')
        AND json_extract(source_json,'$.key')=?1
        AND EXISTS(SELECT 1 FROM ask_requests a WHERE a.request_id=?1 AND
             (a.answered_at IS NOT NULL OR a.canceled_at IS NOT NULL OR a.auto_proceeded_at IS NOT NULL
              OR (a.recipient_kind='user' AND json_extract(source_json,'$.supervisor_question')=1)
             OR (a.purpose='tool_permission' AND (a.parent_session_id IS NULL OR a.blocking=0))))";

/// Supersede the unsettled legacy reminders naming ask `?1` once none of the
/// asks they name still awaits their target session.
pub(crate) fn retire_resolved_ask_reminders_sql() -> String {
    format!(
        "UPDATE effect_intent SET status = 'superseded', terminal_reason = ?3, \
           settled_at = ?2, next_reconcile_at = NULL, host_queued_at = NULL \
         WHERE {UNSETTLED_ASK_REMINDER_PREDICATE} \
           AND instr(payload_json, ?1) > 0 \
           AND EXISTS (SELECT 1 FROM {ASK_REMINDER_ASKS_JSON} named \
                       WHERE json_extract(named.value, '$.ask_id') = ?1) \
           AND NOT EXISTS (SELECT 1 FROM {ASK_REMINDER_ASKS_JSON} named \
                           JOIN ask_requests a \
                             ON a.request_id = json_extract(named.value, '$.ask_id') \
                            WHERE a.answered_at IS NULL AND a.canceled_at IS NULL \
                              AND a.auto_proceeded_at IS NULL \
                              AND (a.purpose <> 'tool_permission' OR a.parent_session_id = effect_intent.target_session))"
    )
}

/// An unsettled wake held because its owner is gone and no live host serves its directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerHeldIntent {
    pub effect_id: String,
    pub effect_type: String,
    pub task_id: Option<String>,
    pub directory: String,
    pub held_since: i64,
}

/// An unsettled intent reported as queued behind a running turn. The original
/// creation time bounds the health exemption even when reports keep refreshing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostQueuedIntent {
    pub effect_id: String,
    pub queued_at: i64,
    pub created_at: i64,
    pub target_session: Option<String>,
}

/// SQL predicate over two `effect_intent` rows, `me` and `sib`, that holds when they carry
/// the same logical delivery: parent notifications about the same task, to the same
/// session, with the same text. Each run of a task mints its own run-scoped notify id, so
/// a task that is revived and ends the same way again produces a second row whose text is
/// identical to the first; once either lands, the parent has seen that message, and the
/// other one is a second attempt at the same delivery rather than news.
pub const LOGICAL_DELIVERY_SIBLING_PREDICATE: &str = "sib.effect_id <> me.effect_id \
    AND me.effect_type = 'notify_parent' AND sib.effect_type = 'notify_parent' \
    AND me.task_id IS NOT NULL AND sib.task_id = me.task_id \
    AND me.target_session IS NOT NULL AND sib.target_session = me.target_session \
    AND CASE WHEN json_valid(sib.payload_json) THEN json_extract(sib.payload_json, '$.parts') END \
        = CASE WHEN json_valid(me.payload_json) THEN json_extract(me.payload_json, '$.parts') END";

/// Candidate selection for the create-orphan reaper, named so its plan can be
/// pinned against the production text.
pub const CREATE_ORPHAN_CANDIDATES_SQL: &str = "SELECT i.task_id, CASE WHEN json_valid(i.result_json) THEN json_extract(i.result_json, '$.sessionId') END AS landed, i.owner_provider \
                 FROM effect_intent i LEFT JOIN manager_task t ON t.background_task_id = i.task_id \
                 WHERE i.effect_type = 'create_session' AND i.status = 'completed' \
                   AND landed IS NOT NULL AND landed != '' \
                   AND ( \
                     t.background_task_id IS NULL \
                     OR (t.recovery_state = 'terminal' \
                         AND (t.session_id IS NULL OR t.session_id = '' OR t.session_id != landed)) \
                     OR (t.recovery_state != 'terminal' \
                         AND t.session_id IS NOT NULL AND t.session_id != '' AND t.session_id != landed) \
                   ) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM effect_intent a \
                     WHERE a.effect_id = 'abort-orphan-' || i.task_id || '-' || landed \
                       AND a.status NOT IN ('superseded','not_sent') \
                   ) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM manager_task t2 \
                     WHERE t2.session_id = landed AND t2.recovery_state != 'terminal' \
                   ) \
                 ORDER BY i.created_at ASC \
                 LIMIT ?1";

fn err(e: impl std::fmt::Display) -> EffectStoreError {
    EffectStoreError(e.to_string())
}

pub(crate) fn effect_body_cleared_conn(
    conn: &rusqlite::Connection,
    id: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT COALESCE(MAX(body_cleared),0) FROM (
        SELECT body_cleared FROM effect_intent WHERE effect_id=?1 UNION ALL
        SELECT body_cleared FROM inbox_attempt WHERE attempt_id=?1)",
        [id],
        |r| r.get(0),
    )
}

pub(crate) fn row_to_intent(row: &Row<'_>) -> rusqlite::Result<EffectIntent> {
    let status_str: String = row.get("status")?;
    Ok(EffectIntent {
        effect_id: row.get("effect_id")?,
        task_id: row.get("task_id")?,
        effect_type: row.get("effect_type")?,
        target_session: row.get("target_session")?,
        owner_provider: row.get("owner_provider")?,
        intent_epoch: row.get("intent_epoch")?,
        transport: row.get("transport")?,
        payload_json: if row.get::<_, bool>("body_cleared")? {
            crate::relay_record::retention::cleared_result_refusal().to_string()
        } else {
            row.get("payload_json")?
        },
        status: EffectStatus::parse(&status_str).unwrap_or(EffectStatus::SentPending),
        result_json: row.get("result_json")?,
        error_code: row.get("error_code")?,
        error_json: row.get("error_json")?,
        reconcile_attempts: row.get("reconcile_attempts")?,
        next_reconcile_at: row.get("next_reconcile_at")?,
        reconcile_deadline: row.get("reconcile_deadline")?,
        terminal_reason: row.get("terminal_reason")?,
        created_at: row.get("created_at")?,
        settled_at: row.get("settled_at")?,
    })
}

/// Ordinary eligibility: due by its own clock and not held. Kept as its own
/// statement so the ordered partial indexes of migration 054 serve it.
pub const DUE_ORDINARY_CLAUSE: &str = "status IN ('sent_pending','outcome_unknown') \
    AND hold_reason IS NULL AND next_reconcile_at IS NOT NULL AND next_reconcile_at <= ?1";

/// Quiet-held eligibility: the recheck clock passed or the policy moved. Read
/// through the quiet-hold partial index of migration 178, named outright
/// because its predicate is an OR the planner would otherwise serve from the
/// type/status index over the whole backlog; the partial index holds only the
/// held rows, so a walk over it is bounded by their count. The two arms were
/// one OR, which no index covered, so each pass scanned and sorted the whole
/// unsettled backlog to find nothing.
pub const DUE_QUIET_HELD_CLAUSE: &str = "status IN ('sent_pending','outcome_unknown') \
    AND hold_reason = 'quiet_window' \
    AND (hold_recheck_at <= ?1 OR hold_policy_revision < (SELECT revision FROM policy_revision WHERE singleton=1))";

const DUE_ACCOUNT_HELD_CLAUSE: &str = "status IN ('sent_pending','outcome_unknown') \
    AND hold_reason = 'account_wait' AND hold_recheck_at <= ?1";

/// The index the quiet-held arm is pinned to.
pub const DUE_QUIET_HELD_INDEX: &str = "effect_intent_quiet_hold_idx";

/// The ordinary and held arms of a class, merged in `next_reconcile_at` order (NULL first, as
/// SQLite orders it) with the pass's limit and offset applied to the merge.
fn due_intents(
    conn: &rusqlite::Connection,
    now: i64,
    class: &str,
    limit: i64,
    offset: i64,
) -> rusqlite::Result<Vec<EffectIntent>> {
    let take = limit.max(0) + offset.max(0);
    let mut merged = Vec::new();
    for (clause, indexed_by) in [
        (DUE_ORDINARY_CLAUSE, String::new()),
        (
            DUE_QUIET_HELD_CLAUSE,
            format!(" INDEXED BY {DUE_QUIET_HELD_INDEX}"),
        ),
        (DUE_ACCOUNT_HELD_CLAUSE, String::new()),
    ] {
        let mut statement = conn.prepare(&format!(
            "{SELECT_INTENT}{indexed_by} WHERE {clause} AND {class} ORDER BY next_reconcile_at ASC LIMIT ?2"
        ))?;
        let rows: Vec<EffectIntent> = statement
            .query_map(params![now, take], row_to_intent)?
            .collect::<Result<_, _>>()?;
        merged.extend(rows);
    }
    merged.sort_by_key(|intent| intent.next_reconcile_at);
    Ok(merged
        .into_iter()
        .skip(offset.max(0) as usize)
        .take(limit.max(0) as usize)
        .collect())
}

pub const SELECT_INTENT: &str = "SELECT body_cleared, effect_id, task_id, effect_type, target_session, owner_provider, \
    intent_epoch, transport, payload_json, status, result_json, error_code, error_json, \
    reconcile_attempts, next_reconcile_at, reconcile_deadline, terminal_reason, created_at, settled_at \
    FROM effect_intent";

fn revival_prompt_intent_sql() -> String {
    format!(
        "{SELECT_INTENT} WHERE task_id = ?1 AND effect_type = 'prompt_session' \
         AND created_at = ?2 AND effect_id != ('initial-prompt-' || ?1) \
         AND substr(effect_id, 1, length('account-reprobe-' || ?1 || '-')) != ('account-reprobe-' || ?1 || '-') \
         ORDER BY effect_id LIMIT 1"
    )
}

/// Settle task-scoped effects that cannot do useful work after the task's terminal CAS.
///
/// The allow-list is intentionally narrower than "all intents for the task":
/// - `discover_orphan` is a probe owned by active-task reconciliation; after terminalization no
///   active owner can consume its answer.
/// - `prompt_session` targets the run that just became terminal, so initial prompts, continuations,
///   and watchdog nudges can no longer be consumed by that run.
/// - `patch_tool_metadata` only repairs controls on a live worker session.
/// - `renudge_parent` repeats an ask that terminal cleanup cancels, while the terminal's own
///   `notify_parent` intent carries the final outcome.
///
/// `create_session` is settled here too: a terminal task cannot bind a newly created session, and
/// leaving an unexecuted create open after an unbound timeout lets a late executor spawn an
/// untracked host session. `abort_session` remains open because it cleans up host-side session
/// state. `notify_parent` also remains open because it is the terminal transition's durable
/// delivery to the parent. Unknown future kinds stay open until their terminal semantics are
/// deliberately classified here.
pub(crate) fn settle_moot_task_intents_tx(
    tx: &rusqlite::Transaction<'_>,
    task_id: &str,
    task_terminal_state: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let terminal_reason = format!("task_terminal:{task_terminal_state}");
    tx.execute(
        "UPDATE effect_intent
         SET status='superseded',settled_at=?3,next_reconcile_at=NULL,terminal_reason=?2
         WHERE task_id=?1 AND settled_at IS NULL
           AND status IN ('sent_pending','outcome_unknown','not_sent')
           AND effect_type IN ('discover_orphan','prompt_session','patch_tool_metadata','renudge_parent','create_session')",
        params![task_id, terminal_reason, now],
    )
}

impl AlfonsoCoreStore {
    /// Settle the open intents of tasks that are already terminal, by the same rule the
    /// terminal transition applies (`settle_moot_task_intents_tx`).
    ///
    /// The terminal transition only settles intents that exist when it commits. An intent
    /// recorded afterwards (a reminder whose send was decided while the worker was still
    /// running and recorded once it had finished) would otherwise stay open for good: the
    /// reconciler holds a finalization reminder for a finished worker rather than sending
    /// it, so nothing ever settles the row and the delivery-backlog health stays degraded.
    /// Only intents created at or before `created_before` are swept, so a prompt recorded
    /// moments ago, while its task is being brought back to life, is left alone. Returns
    /// the number of intents settled.
    pub fn settle_moot_intents_for_terminal_tasks(
        &self,
        created_before: i64,
        now: i64,
    ) -> EffectStoreResult<usize> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let tasks: Vec<(String, String)> = {
                let mut statement = tx.prepare(
                    "SELECT DISTINCT t.background_task_id, t.task_state
                       FROM effect_intent e
                       JOIN manager_task t ON t.background_task_id = e.task_id
                      WHERE e.settled_at IS NULL
                        AND e.status IN ('sent_pending','outcome_unknown','not_sent')
                        AND e.created_at <= ?1
                        AND t.task_state IN ('completed','error','cancelled','interrupt')",
                )?;
                let rows = statement
                    .query_map([created_before], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<Result<_, _>>()?;
                rows
            };
            let mut settled = 0;
            for (task_id, state) in &tasks {
                settled += settle_moot_task_intents_tx(&tx, task_id, state, now)?;
            }
            if settled > 0 {
                crate::inbox::reconcile_adopted_legacy_tx(&tx, now)?;
            }
            tx.commit_input()?;
            Ok(settled)
        })
        .map_err(err)
    }

    /// Check the live asks and campaign, trim obsolete asks, and optionally stamp the
    /// hand-off in one write transaction. An immediate transaction serializes this decision
    /// with answers, dismissals and campaign supersession, including writers on other
    /// connections. The caller renders only the surviving asks, without further store reads.
    /// Always return the durable payload rather than a caller's earlier snapshot.
    pub fn recheck_ask_reminder(
        &self,
        effect_id: &str,
        now: i64,
        release: bool,
        render_pending: impl FnOnce(&[AskReminder]) -> String,
    ) -> EffectStoreResult<AskReminderRecheck> {
        self.recheck_ask_reminder_inner(effect_id, now, release, false, render_pending)
    }

    /// A reminder already held by a plugin is an existing hand-off, not a new
    /// cadence decision. Recheck live asks without dropping open ones for backoff.
    pub fn recheck_ask_reminder_before_native_injection(
        &self,
        effect_id: &str,
        now: i64,
        render_pending: impl FnOnce(&[AskReminder]) -> String,
    ) -> EffectStoreResult<AskReminderRecheck> {
        self.recheck_ask_reminder_inner(effect_id, now, false, true, render_pending)
    }

    fn recheck_ask_reminder_inner(
        &self,
        effect_id: &str,
        now: i64,
        release: bool,
        ignore_backoff: bool,
        render_pending: impl FnOnce(&[AskReminder]) -> String,
    ) -> EffectStoreResult<AskReminderRecheck> {
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let intent = tx
                .query_row(
                    "SELECT * FROM effect_intent WHERE effect_id = ?1",
                    [effect_id],
                    row_to_intent,
                )
                .optional()?;
            let Some(intent) = intent else {
                return Ok(AskReminderRecheck::Retired);
            };
            let mut payload: Value =
                serde_json::from_str(&intent.payload_json).unwrap_or(Value::Null);
            let Some(asks) = payload
                .get("ask_reminder")
                .and_then(|marker| marker.get("asks"))
                .and_then(Value::as_array)
            else {
                return Ok(AskReminderRecheck::NotAReminder);
            };
            if !matches!(
                intent.status,
                EffectStatus::SentPending | EffectStatus::OutcomeUnknown
            ) && !(intent.status == EffectStatus::NotSent && intent.settled_at.is_none())
            {
                return Ok(AskReminderRecheck::Retired);
            }
            let mut paused_ids = Vec::new();
            for named in asks {
                if let Some(id) = named.get("ask_id").and_then(Value::as_str) {
                    let paused: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM ask_requests a JOIN manager_task_pause p ON p.background_task_id=a.task_id WHERE a.request_id=?1 AND p.resumed_at IS NULL)", [id], |row| row.get(0))?;
                    if paused { paused_ids.push(id.to_string()); }
                }
            }
            // Only releases that froze request bodies can leave a snapshot here.
            let frozen: bool = tx.query_row(
                "SELECT host_effect_params_json IS NOT NULL FROM effect_intent WHERE effect_id = ?1",
                [effect_id],
                |row| row.get(0),
            )?;
            if !paused_ids.is_empty() && (frozen || paused_ids.len() == asks.len()) {
                return Ok(AskReminderRecheck::OwnerPaused);
            }
            match crate::delivery_currentness::delivery_recheck_conn(&tx, crate::delivery_currentness::RecheckTarget::Intent(effect_id), now, ignore_backoff)? {
                decision @ (crate::delivery_currentness::DeliveryRecheck::AskResolved | crate::delivery_currentness::DeliveryRecheck::AskBackoff) => {
                    let reason = if matches!(decision, crate::delivery_currentness::DeliveryRecheck::AskBackoff) { "ask_reminder_backoff" } else { ASK_REMINDER_RESOLVED_REASON };
                    tx.execute("UPDATE effect_intent SET status='superseded',terminal_reason=?3,settled_at=?2,next_reconcile_at=NULL,host_queued_at=NULL WHERE effect_id=?1", params![effect_id,now,reason])?;
                    tx.commit()?;
                    return Ok(AskReminderRecheck::Retired);
                }
                _ => {}
            }
            if frozen {
                // At least one named question is still unanswered. Retrying the same
                // effect ID must preserve its first host payload, even if other
                // questions in that payload have since been answered.
                return Ok(AskReminderRecheck::Pending(payload));
            }
            let mut pending = Vec::with_capacity(asks.len());
            let mut markers = Vec::with_capacity(asks.len());
            let mut count_ids = Vec::new();
            let mut rewrite = false;
            let mut backed_off = false;
            let released = payload["ask_reminder"]["released_at"].as_i64().is_some();
            for named in asks {
                let Some(ask_id) = named.get("ask_id").and_then(Value::as_str) else {
                    continue;
                };
                if paused_ids.iter().any(|id| id == ask_id) { continue; }
                if reminder_ask_pending_conn(&tx, ask_id, intent.target_session.as_deref())? {
                    let ask = crate::ask::get_ask_conn(&tx, ask_id)?.unwrap();
                    let state = crate::ask::ask_reminder_state_conn(&tx, ask_id)?.unwrap();
                    let framing_key = ask_reminder_framing_key(&ask, state.revision);
                    // Replaying one already-released delivery is not a new reminder.
                    // A changed revision, even in an in-flight wake, needs a fresh full copy.
                    let same_release = released
                        && state.count > 0
                        && named["framing_key"].as_str() == Some(&framing_key);
                    if !ignore_backoff && !same_release && !state.is_due(&ask, now) {
                        backed_off = true;
                        continue;
                    }
                    let full = if same_release {
                        named["full"].as_bool().unwrap_or(true)
                    } else {
                        state.count == 0
                    };
                    let question = if full {
                        ask.question.clone()
                    } else {
                        ask.question
                            .lines()
                            .next()
                            .unwrap_or_default()
                            .chars()
                            .take(120)
                            .collect()
                    };
                    let deadline_warning = state.deadline_warning_due(&ask, now);
                    rewrite |= !full
                        || state.revision != named["revision"].as_i64().unwrap_or(1)
                        || named["framing_key"]
                            .as_str()
                            .is_some_and(|key| key != framing_key);
                    rewrite |= deadline_warning;
                    markers.push(json!({
                        "ask_id": ask_id, "question": question, "revision": state.revision,
                        "framing_key": framing_key, "full": full,
                        "full_notice": named["full_notice"],
                    }));
                    if release && !same_release {
                        count_ids.push(ask_id.to_owned());
                    }
                    pending.push(AskReminder {
                        age_ms: now.saturating_sub(ask.asked_at).max(0),
                        ask,
                        full,
                        deadline_warning,
                        full_notice: named["full_notice"].as_str().map(str::to_owned),
                    });
                }
            }
            if pending.is_empty() {
                if !paused_ids.is_empty() { return Ok(AskReminderRecheck::OwnerPaused); }
                let reason = if backed_off {
                    "ask_reminder_backoff"
                } else {
                    ASK_REMINDER_RESOLVED_REASON
                };
                tx.execute(
                    "UPDATE effect_intent SET status = 'superseded', terminal_reason = ?3,
                       settled_at = ?2, next_reconcile_at = NULL, host_queued_at = NULL
                     WHERE effect_id = ?1",
                    params![effect_id, now, reason],
                )?;
                tx.commit()?;
                return Ok(AskReminderRecheck::Retired);
            }
            if rewrite || pending.len() != asks.len() {
                payload["parts"] = json!([{"type": "text", "text": render_pending(&pending)}]);
            }
            payload["ask_reminder"]["asks"] = json!(markers);
            payload["ask_reminder"]["deadline_warning"] =
                json!(pending.iter().any(|ask| ask.deadline_warning));
            if release {
                // A replay of the same framing is not another hand-off. Retain
                // its first release stamp so drain ticks do not dirty the WAL.
                // A newly released framing still stamps and counts the release.
                if !released || !count_ids.is_empty() {
                    payload["ask_reminder"]["released_at"] = json!(now);
                }
                for id in count_ids {
                    tx.execute(
                        "UPDATE ask_requests SET reminder_count = reminder_count + 1,
                           last_reminded_at = ?2 WHERE request_id = ?1",
                        params![id, now],
                    )?;
                }
            }
            let payload_json = payload.to_string();
            let clear_host_queue = release && !released;
            // Keep the immediate transaction: answers on other connections must
            // still serialize with this decision. Only unchanged writes are skipped.
            if payload_json != intent.payload_json || clear_host_queue {
                tx.execute(
                    "UPDATE effect_intent SET payload_json = ?2,
                       host_queued_at = CASE WHEN ?3 THEN NULL ELSE host_queued_at END
                     WHERE effect_id = ?1",
                    // A replay must retain Pi's queue report; clearing it would
                    // withdraw the copy already waiting in Pi and invent backlog.
                    params![effect_id, payload_json, clear_host_queue],
                )?;
            }
            tx.commit()?;
            Ok(AskReminderRecheck::Pending(payload))
        })
        .map_err(err)
    }

    /// A plugin generation change is not evidence that an earlier copy was
    /// never presented. Its adopted item stays unconfirmed and follows the
    /// legacy intent's eventual receipt; no successor intent is minted here.
    pub fn remint_held_plugin_ask_intent(
        &self,
        _effect_id: &str,
        _generation: u64,
        _now: i64,
        _render_pending: impl Fn(&[AskReminder]) -> String,
    ) -> EffectStoreResult<Vec<EffectIntent>> {
        Ok(Vec::new())
    }
}
impl AlfonsoCoreStore {
    /// Whether a recent, unsettled prompt can still be taking its turn before a
    /// missing-declaration reminder. An older receipt remains unsettled, but must
    /// not postpone that reminder indefinitely.
    pub fn has_unsettled_prompt_since(
        &self,
        target_session: &str,
        cutoff: i64,
    ) -> EffectStoreResult<bool> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM effect_intent \
                 WHERE target_session = ?1 AND effect_type = 'prompt_session' \
                    AND status IN ('sent_pending', 'outcome_unknown', 'waiting_on_run') \
                    AND created_at > ?2)",
                params![target_session, cutoff],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    /// Count effect-intent rows whose effect_id starts with `prefix`. Read-only
    /// observability/test helper: `with_conn` is crate-private, so outside callers
    /// need a named query to inspect the intent log.
    pub fn count_effect_intents_with_prefix(&self, prefix: &str) -> EffectStoreResult<i64> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM effect_intent WHERE effect_id LIKE ?1",
                params![format!("{prefix}%")],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }
}

impl EffectStore for AlfonsoCoreStore {
    fn rehome_intent_owners(
        &self,
        from_provider: &str,
        to_provider: &str,
        now: i64,
    ) -> EffectStoreResult<usize> {
        self.with_conn(|conn| {
            // Only UNSETTLED intents move: a settled/retired row is history and keeps its
            // original owner for the audit trail. Reset the stamped epoch so a late reply from
            // the old channel cannot settle the row after recovery re-homes it. Mark re-homed
            // rows due immediately so the reconciler redrives them on the successor this tick.
            // A Pi-routed row only moves to a Pi plugin owner: an
            // OpenCode host rejects a Pi payload, so such a row stays put until Pi returns.
            let changed = conn.execute(
                "UPDATE effect_intent SET owner_provider = ?2, intent_epoch = 0, next_reconcile_at = ?3, \
                 owner_held_since = NULL, owner_held_directory = NULL, host_queued_at = NULL \
                 WHERE owner_provider = ?1 AND status IN ('sent_pending','outcome_unknown') AND harness_callback_checkpoint IS NULL \
                   AND effect_type != 'kill_worker_scope' \
                   AND (?2 LIKE 'pi-plugin:%' OR (transport IS NOT 'pi_plugin' \
                        AND owner_provider NOT LIKE 'pi-plugin:%'))",
                params![from_provider, to_provider, now],
            )?;
            Ok(changed)
        })
        .map_err(err)
    }

    fn rehome_intent_owner(
        &self,
        effect_id: &str,
        from_provider: &str,
        to_provider: &str,
        now: i64,
    ) -> EffectStoreResult<bool> {
        self.with_conn(|conn| {
            // Same transport fence as `rehome_intent_owners`: a Pi-routed row never moves to an
            // OpenCode host, whichever caller picked that host as the successor.
            let changed = conn.execute(
                "UPDATE effect_intent SET owner_provider = ?3, intent_epoch = 0, next_reconcile_at = ?4, \
                 owner_held_since = NULL, owner_held_directory = NULL, host_queued_at = NULL \
                 WHERE effect_id = ?1 AND owner_provider = ?2 AND effect_type != 'kill_worker_scope' \
                   AND status IN ('sent_pending','outcome_unknown') \
                   AND (?3 LIKE 'pi-plugin:%' OR (transport IS NOT 'pi_plugin' \
                        AND owner_provider NOT LIKE 'pi-plugin:%'))",
                params![effect_id, from_provider, to_provider, now],
            )?;
            Ok(changed > 0)
        })
        .map_err(err)
    }

    fn record_intent(
        &self,
        input: &RecordIntentInput,
        now: i64,
    ) -> EffectStoreResult<RecordOutcome> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            // Pre-read the existing row (if any) to decide the at-most-once disposition.
            let existing: Option<EffectIntent> = tx
                .query_row(&format!("{SELECT_INTENT} WHERE effect_id = ?1"), params![input.effect_id], row_to_intent)
                .optional()?;
            if existing.is_none() && effect_body_cleared_conn(&tx, &input.effect_id)? {
                return Err(rusqlite::Error::InvalidParameterName(crate::relay_record::RESULT_NO_LONGER_HELD.into()));
            }
            if let Some(mut row) = existing {
                if effect_body_cleared_conn(&tx, &row.effect_id)? {
                    // Identity dedupe still succeeds, but even a retired id can
                    // no longer be re-armed with replacement executable bytes.
                    // Return a refusal disposition without rewriting the durable
                    // outcome; generic effect replay reads these error fields.
                    row.status = EffectStatus::Terminal;
                    row.result_json = None;
                    row.error_code = Some(crate::relay_record::RESULT_NO_LONGER_HELD.into());
                    row.error_json = None;
                    tx.commit()?;
                    return Ok(RecordOutcome::AlreadySettled(row));
                }
                match row.status {
                    // Already ran → serve the stored outcome, do NOT re-arm/re-run.
                    EffectStatus::Completed | EffectStatus::Terminal => {
                        tx.commit()?;
                        return Ok(RecordOutcome::AlreadySettled(row));
                    }
                    // In flight (another dispatch owns it, or awaiting reconcile) → single-flight.
                    EffectStatus::SentPending | EffectStatus::OutcomeUnknown | EffectStatus::WaitingOnRun => {
                        tx.commit()?;
                        return Ok(RecordOutcome::InFlight(row));
                    }
                    // Retired (superseded/not_sent: provably not running) → fall through + re-arm.
                    EffectStatus::Superseded | EffectStatus::NotSent => {}
                }
            }
            // Born due for the reconciler (next_reconcile_at = now + grace, NOT NULL): a dispatch
            // that records the intent then crashes/errors BEFORE settle leaves a `sent_pending`
            // row that the reconciler must still pick up. With a NULL due time the due-query
            // skips it forever → strand. The grace exceeds the host call timeout, so a normal
            // dispatch settles (clearing the due time) before any reconcile attempt.
            let due = now + RECORD_INTENT_RECONCILE_GRACE_MS;
            // Fresh INSERT, or re-arm a RETIRED row back to sent_pending (the create-retry /
            // restart-requeue path re-issues the SAME deterministic effect_id).
            tx.execute(
                "INSERT INTO effect_intent (effect_id, task_id, effect_type, target_session, \
                    owner_provider, intent_epoch, transport, payload_json, status, next_reconcile_at, reconcile_deadline, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'sent_pending', ?9, ?10, ?11) \
                 ON CONFLICT(effect_id) DO UPDATE SET \
                    task_id = excluded.task_id, effect_type = excluded.effect_type, \
                    target_session = excluded.target_session, owner_provider = excluded.owner_provider, \
                    intent_epoch = excluded.intent_epoch, transport = excluded.transport, \
                    payload_json = excluded.payload_json, status = 'sent_pending', \
                    result_json = NULL, error_code = NULL, error_json = NULL, \
                    reconcile_attempts = 0, next_reconcile_at = excluded.next_reconcile_at, \
                    reconcile_deadline = excluded.reconcile_deadline, terminal_reason = NULL, \
                    settled_at = NULL, created_at = excluded.created_at",
                params![
                    input.effect_id,
                    input.task_id,
                    input.effect_type,
                    input.target_session,
                    input.owner_provider,
                    input.intent_epoch,
                    input.transport,
                    input.payload_json,
                    due,
                    input.reconcile_deadline,
                    now,
                ],
            )?;
            if let Some(task) = input
                .task_id
                .as_deref()
                .filter(|_| input.effect_type == "prompt_session")
            {
                crate::worker_prompt::accept_draft(&tx, task, &input.effect_id)?;
            }
            let armed = tx.query_row(
                &format!("{SELECT_INTENT} WHERE effect_id = ?1"),
                params![input.effect_id],
                row_to_intent,
            )?;
            tx.commit()?;
            prefrontal_core::write_ledger::credit(prefrontal_core::write_ledger::Domain::EffectOutbox, input.task_id.as_deref().unwrap_or(""), input.payload_json.len() as u64, 0);
            Ok(RecordOutcome::Armed(armed))
        })
        .map_err(err)
    }

    fn record_orphan_abort_if_unowned(
        &self,
        input: &RecordIntentInput,
        guard_session_id: &str,
        owner_task_id: &str,
        now: i64,
    ) -> EffectStoreResult<OrphanAbortGuard> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            // ATOMIC ownership guard: is the session bound to ANY non-terminal task: a DIFFERENT
            // task that adopted it in the race window, OR the SAME owner_task that a concurrent
            // start_task_body just bound it to? Either way it is a LIVE runner, NOT an orphan, so do
            // not record/abort. Guarding the SAME task too is load-bearing: the conflict loop's
            // per-session `own_now` re-read is FAIL-OPEN (a transient get_task error reads None and
            // would fall through to abort the task's OWN session); doing the same-task ownership
            // check INSIDE this transaction makes that fail-open safe: a just-bound own session is
            // never killed. (owner_task_id is retained for diagnostics/symmetry; the predicate no
            // longer excludes it.)
            let owned: bool = tx.query_row(
                "SELECT EXISTS ( \
                   SELECT 1 FROM manager_task \
                   WHERE session_id = ?1 AND recovery_state != 'terminal' \
                 )",
                params![guard_session_id],
                |r| r.get(0),
            )?;
            let _ = owner_task_id;
            if owned {
                tx.commit()?;
                return Ok(OrphanAbortGuard::OwnedElsewhere);
            }
            // No competing owner → record the abort intent in the SAME transaction (disposition
            // mirrors record_intent: serve settled / single-flight in-flight / re-arm retired).
            let existing: Option<EffectIntent> = tx
                .query_row(&format!("{SELECT_INTENT} WHERE effect_id = ?1"), params![input.effect_id], row_to_intent)
                .optional()?;
            if let Some(row) = existing {
                match row.status {
                    EffectStatus::Completed | EffectStatus::Terminal => {
                        tx.commit()?;
                        return Ok(OrphanAbortGuard::Recorded(RecordOutcome::AlreadySettled(row)));
                    }
                    EffectStatus::SentPending | EffectStatus::OutcomeUnknown | EffectStatus::WaitingOnRun => {
                        tx.commit()?;
                        return Ok(OrphanAbortGuard::Recorded(RecordOutcome::InFlight(row)));
                    }
                    EffectStatus::Superseded | EffectStatus::NotSent => {}
                }
            }
            let due = now + RECORD_INTENT_RECONCILE_GRACE_MS;
            tx.execute(
                "INSERT INTO effect_intent (effect_id, task_id, effect_type, target_session, \
                    owner_provider, intent_epoch, transport, payload_json, status, next_reconcile_at, reconcile_deadline, created_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'sent_pending', ?9, ?10, ?11) \
                 ON CONFLICT(effect_id) DO UPDATE SET \
                    task_id = excluded.task_id, effect_type = excluded.effect_type, \
                    target_session = excluded.target_session, owner_provider = excluded.owner_provider, \
                    intent_epoch = excluded.intent_epoch, transport = excluded.transport, \
                    payload_json = excluded.payload_json, status = 'sent_pending', \
                    result_json = NULL, error_code = NULL, error_json = NULL, \
                    reconcile_attempts = 0, next_reconcile_at = excluded.next_reconcile_at, \
                    reconcile_deadline = excluded.reconcile_deadline, terminal_reason = NULL, \
                    settled_at = NULL, created_at = excluded.created_at",
                params![
                    input.effect_id, input.task_id, input.effect_type, input.target_session,
                    input.owner_provider, input.intent_epoch, input.transport, input.payload_json,
                    due, input.reconcile_deadline, now,
                ],
            )?;
            let armed = tx.query_row(
                &format!("{SELECT_INTENT} WHERE effect_id = ?1"),
                params![input.effect_id],
                row_to_intent,
            )?;
            tx.commit()?;
            Ok(OrphanAbortGuard::Recorded(RecordOutcome::Armed(armed)))
        })
        .map_err(err)
    }

    fn has_unsettled_intent_for_target(
        &self,
        target_session: &str,
        effect_type: &str,
    ) -> EffectStoreResult<bool> {
        self.with_conn(|conn| {
            let n: i64 = conn.query_row(
                "SELECT COUNT(*) FROM effect_intent \
                 WHERE target_session = ?1 AND effect_type = ?2 \
                    AND status IN ('sent_pending', 'outcome_unknown', 'waiting_on_run')",
                params![target_session, effect_type],
                |r| r.get(0),
            )?;
            Ok(n > 0)
        })
        .map_err(err)
    }

    fn revival_prompt_intent(
        &self,
        task_id: &str,
        run_started_at: i64,
    ) -> EffectStoreResult<Option<EffectIntent>> {
        self.with_read(|conn| {
            conn.prepare_cached(&revival_prompt_intent_sql())?
                .query_row(params![task_id, run_started_at], row_to_intent)
                .optional()
        })
        .map_err(err)
    }

    fn list_terminal_unbound_create_orphans(
        &self,
        limit: i64,
    ) -> EffectStoreResult<Vec<(String, String, String)>> {
        self.with_conn(|conn| {
            // A COMPLETED create_session whose task is TERMINAL but whose landed session was never
            // bound to that task (session_id NULL/empty, or different). json_extract pulls the
            // sessionId out of the intent's result_json. We only return rows where the landed id is
            // present + non-empty + not the task's bound session.
            // EXCLUDE rows whose orphan abort is ACTIVE OR settled: any abort-orphan-{task}-{landed}
            // intent NOT retired (status NOT IN superseded/not_sent). This must cover IN-FLIGHT
            // (sent_pending/outcome_unknown) aborts, not only completed/terminal ones: the reaper
            // paginates up to 64x/tick, and an in-flight abort cannot transition within the same tick,
            // so a completed-only exclusion would re-return the SAME page every iteration (a CPU/DB
            // HOT-LOOP under a create-conflict backlog). With the broader exclusion the row drops out
            // as soon as its abort is recorded (sent_pending) → the reaper is self-draining + the
            // pagination terminates. ORDER BY oldest-first so a backlog drains deterministically.
            // LEFT JOIN (NOT inner): a create_session intent whose `manager_task` row is GONE
            // (t.* NULL) still describes a landed host session that no task will ever bind → it must
            // be reaped, not silently dropped. An INNER JOIN would skip it, leaking the runner. (No
            // manager_task delete path exists today, so this is defense-in-depth, but it eliminates
            // the leak class if task-row GC is ever added.) THREE reap lanes:
            //   (1) task GONE → the landed session has no owner;
            //   (2) task TERMINAL + unbound/bound-to-a-different-session → unbound orphan;
            //   (3) task NON-TERMINAL (e.g. running) but bound to a DIFFERENT session than `landed`.
            // Lane (3) closes the leak where reconcile_create_intent settled the create Completed but
            // its orphan-abort then failed to persist for a task that bound a different session: the
            // create is consumed, so only this reaper recovers the landed session. The reaper's abort
            // runs through record_orphan_abort_if_unowned, which atomically refuses to abort ANY
            // non-terminal owner's session, so listing a still-owned session here can never kill a
            // live runner. BUT a session ADOPTED by a live OTHER task (lane 3, or a terminal Task A
            // whose landed session Task B adopted) would otherwise be returned EVERY tick: the guard
            // no-ops (OwnedElsewhere) and records NO abort, so the `abort-orphan` NOT EXISTS never
            // excludes it → a perpetual reaper query loop. The final NOT EXISTS(manager_task t2 ...
            // non-terminal owner of `landed`) excludes a legitimately-adopted session so the reaper
            // only returns genuinely-orphaned (unowned) sessions.
            // json_extract RAISES "malformed JSON" on a corrupt result_json, which would abort this
            // WHOLE query every pass (a GLOBAL reaper poison from ONE corrupt row, not a per-row
            // blindspot). Guard every result_json extraction with `json_valid`: a corrupt row yields
            // landed = NULL → excluded here (it is instead handled by the module's corrupt-create
            // discover_orphan path, which carries the intact title token).
            let mut stmt = conn.prepare(CREATE_ORPHAN_CANDIDATES_SQL)?;
            let rows = stmt
                .query_map(params![limit], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn get_intent(&self, effect_id: &str) -> EffectStoreResult<Option<EffectIntent>> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("{SELECT_INTENT} WHERE effect_id = ?1"),
                params![effect_id],
                row_to_intent,
            )
            .optional()
        })
        .map_err(err)
    }

    fn record_dispatch_error(
        &self,
        effect_id: &str,
        expected_epoch: i64,
        error_json: &str,
    ) -> EffectStoreResult<bool> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE effect_intent SET error_json = ?3 \
                 WHERE effect_id = ?1 AND intent_epoch = ?2 \
                 AND status IN ('sent_pending', 'outcome_unknown')",
                params![effect_id, expected_epoch, error_json],
            )
            .map(|changed| changed == 1)
        })
        .map_err(err)
    }

    fn settle_intent(
        &self,
        effect_id: &str,
        expected_epoch: i64,
        outcome: &IntentOutcome,
        now: i64,
    ) -> EffectStoreResult<SettleOutcome> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let (status, result_json, error_code, error_json): (
                EffectStatus,
                Option<String>,
                Option<String>,
                Option<String>,
            ) = match outcome {
                IntentOutcome::Completed { result_json } => {
                    (EffectStatus::Completed, Some(result_json.clone()), None, None)
                }
                IntentOutcome::NotSent => (EffectStatus::NotSent, None, None, None),
                IntentOutcome::OutcomeUnknown => (EffectStatus::OutcomeUnknown, None, None, None),
                IntentOutcome::WaitingOnRun { run_id } => (EffectStatus::WaitingOnRun, Some(json!({"run_id":run_id}).to_string()), None, None),
                IntentOutcome::Terminal { error_code, error_json } => {
                    (EffectStatus::Terminal, None, error_code.clone(), error_json.clone())
                }
            };
            // outcome_unknown is NOT terminal: the effect may have run, so it must be
            // reconciled against host state. Schedule it due NOW (the bounded-reconcile
            // loop picks up next_reconcile_at <= now) and leave settled_at NULL: a NULL
            // settled_at marks "still needs resolution". The terminal outcomes
            // (completed/terminal/not_sent) stamp settled_at and need no reconcile.
            // A known run admission also has no reconcile clock, but stays non-delivered:
            // the originating run's terminal status owns its remaining transition.
            let (settled_at, next_reconcile_at): (Option<i64>, Option<i64>) = match outcome {
                IntentOutcome::OutcomeUnknown => (None, Some(now)),
                IntentOutcome::WaitingOnRun { .. } => (None, None),
                _ => (Some(now), None),
            };
            // CAS: only settle if STILL sent_pending at the expected epoch. A late
            // outcome from a superseded connection (intent_epoch advanced, or already
            // settled) loses; never overwrites a terminal state.
            let terminal_reason = (status == EffectStatus::Terminal)
                .then(|| error_code.clone())
                .flatten();
            let changed = tx.execute(
                "UPDATE effect_intent SET status = ?3, result_json = ?4, error_code = ?5, \
                 error_json = CASE WHEN ?3 = 'outcome_unknown' THEN COALESCE(?6, error_json) ELSE ?6 END, \
                 settled_at = ?7, next_reconcile_at = ?8, terminal_reason = ?9 \
                 WHERE effect_id = ?1 AND status = 'sent_pending' AND intent_epoch = ?2",
                params![effect_id, expected_epoch, status.as_str(), result_json, error_code, error_json, settled_at, next_reconcile_at, terminal_reason],
            )?;
            if changed == 1 {
                if settled_at.is_some() {
                    crate::session_scope::invalidate_scope_after_runner_abort_tx(&tx, effect_id)?;
                }
                crate::tool_permission::release_tool_permission_wait_for_admitted_prompt_conn(&tx, effect_id)?;
                if let IntentOutcome::Completed { result_json } = outcome {
                    record_head_delivery_conn(&tx, effect_id, now)?;
                    crate::phone_message::record_result_landing(&tx, effect_id, result_json)?;
                }
                crate::inbox::reconcile_adopted_legacy_tx(&tx, now)?;
            }
            tx.commit_input()?;
            Ok(if changed == 1 { SettleOutcome::Applied } else { SettleOutcome::Lost })
        })
        .map_err(err)
    }

    fn supersede_intent(&self, effect_id: &str, now: i64) -> EffectStoreResult<bool> {
        self.supersede_intent_with_reason(effect_id, "explicit_supersession", now)
    }

    fn supersede_intent_with_reason(
        &self,
        effect_id: &str,
        reason: &str,
        now: i64,
    ) -> EffectStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let changed = tx.execute(
                "UPDATE effect_intent SET status = 'superseded', settled_at = ?2, \
                 terminal_reason = ?3, next_reconcile_at = NULL \
                 WHERE effect_id = ?1 AND status = 'sent_pending'",
                params![effect_id, now, reason],
            )?;
            if changed == 1 {
                crate::session_scope::invalidate_scope_after_runner_abort_tx(&tx, effect_id)?;
            }
            crate::inbox::reconcile_adopted_legacy_tx(&tx, now)?;
            tx.commit_input()?;
            Ok(changed > 0)
        })
        .map_err(err)
    }

    fn retire_intent_for_deleted_target(
        &self,
        effect_id: &str,
        now: i64,
    ) -> EffectStoreResult<bool> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            // Retire pending/unknown deliveries and run-owned admissions (unlike supersede_intent, which only
            // touches sent_pending). The deletion cascade uses this for a notify toward a provably-
            // deleted parent: an already-outcome_unknown notify (the eager dispatch parked it
            // ambiguous) would otherwise linger in the reconcile loop until it 404-settles. Retiring
            // it to superseded is race-safe vs the reconciler: resolve_reconciled_intent CASes from
            // outcome_unknown, so whoever writes first wins and the other no-ops; a superseded
            // intent is never dispatched, which is the desired end state (the target is gone).
            let changed = tx.execute(
                "UPDATE effect_intent SET status = 'superseded', settled_at = ?2 \
                  WHERE effect_id = ?1 AND status IN ('sent_pending', 'outcome_unknown', 'waiting_on_run')",
                params![effect_id, now],
            )?;
            if changed == 1 {
                crate::session_scope::invalidate_scope_after_runner_abort_tx(&tx, effect_id)?;
            }
            tx.commit()?;
            Ok(changed > 0)
        })
        .map_err(err)
    }

    fn resolve_reconciled_intent(
        &self,
        effect_id: &str,
        outcome: &IntentOutcome,
        now: i64,
    ) -> EffectStoreResult<SettleOutcome> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let (status, result_json, error_code, error_json): (
                EffectStatus,
                Option<String>,
                Option<String>,
                Option<String>,
            ) = match outcome {
                IntentOutcome::Completed { result_json } => {
                    (EffectStatus::Completed, Some(result_json.clone()), None, None)
                }
                IntentOutcome::NotSent => (EffectStatus::NotSent, None, None, None),
                // Resolving back to outcome_unknown is meaningless; the loop should
                // reschedule instead. Treat it as a no-op terminal guard.
                IntentOutcome::OutcomeUnknown => (EffectStatus::OutcomeUnknown, None, None, None),
                IntentOutcome::WaitingOnRun { run_id } => (EffectStatus::WaitingOnRun, Some(json!({"run_id":run_id}).to_string()), None, None),
                IntentOutcome::Terminal { error_code, error_json } => {
                    (EffectStatus::Terminal, None, error_code.clone(), error_json.clone())
                }
            };
            // Resolve an unknown delivery or a run-owned admission. Waiting is not terminal;
            // a sealed-undelivered run moves back to unknown for its next-turn admission.
            // Never overwrite completed/terminal/retired receipts with a late run observation.
            let terminal_reason = (status == EffectStatus::Terminal)
                .then(|| error_code.clone())
                .flatten();
            let settled_at = (!matches!(
                outcome,
                IntentOutcome::WaitingOnRun { .. } | IntentOutcome::OutcomeUnknown
            )).then_some(now);
            let changed = tx.execute(
                "UPDATE effect_intent SET status = ?2, result_json = ?3, error_code = ?4, error_json = ?5, \
                 settled_at = ?6, next_reconcile_at = ?8, terminal_reason = ?7 \
                 WHERE effect_id = ?1 AND (status = 'waiting_on_run' OR (status = 'outcome_unknown' AND ?2 <> 'outcome_unknown'))",
                params![effect_id, status.as_str(), result_json, error_code, error_json, settled_at,
                    terminal_reason, if matches!(outcome, IntentOutcome::OutcomeUnknown) { Some(now) } else { None }],
            )?;
            if changed == 1 {
                if settled_at.is_some() {
                    crate::session_scope::invalidate_scope_after_runner_abort_tx(&tx, effect_id)?;
                }
                crate::tool_permission::release_tool_permission_wait_for_admitted_prompt_conn(&tx, effect_id)?;
                if let IntentOutcome::Completed { result_json } = outcome {
                    record_head_delivery_conn(&tx, effect_id, now)?;
                    crate::phone_message::record_result_landing(&tx, effect_id, result_json)?;
                }
                crate::inbox::reconcile_adopted_legacy_tx(&tx, now)?;
            }
            tx.commit_input()?;
            Ok(if changed == 1 { SettleOutcome::Applied } else { SettleOutcome::Lost })
        })
        .map_err(err)
    }

    fn terminalize_reconciled_intent(
        &self,
        effect_id: &str,
        reason: &str,
        now: i64,
    ) -> EffectStoreResult<SettleOutcome> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            // CAS from outcome_unknown to a terminal state with the give-up reason.
            let changed = tx.execute(
                "UPDATE effect_intent SET status = 'terminal', terminal_reason = ?2, \
                 settled_at = ?3, next_reconcile_at = NULL \
                 WHERE effect_id = ?1 AND status = 'outcome_unknown'",
                params![effect_id, reason, now],
            )?;
            if changed == 1 {
                crate::session_scope::invalidate_scope_after_runner_abort_tx(&tx, effect_id)?;
            }
            tx.commit()?;
            Ok(if changed == 1 {
                SettleOutcome::Applied
            } else {
                SettleOutcome::Lost
            })
        })
        .map_err(err)
    }

    fn list_intents_to_resweep(
        &self,
        owner_provider: &str,
        current_epoch: i64,
    ) -> EffectStoreResult<Vec<EffectIntent>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "{SELECT_INTENT} WHERE owner_provider = ?1 AND status = 'sent_pending' AND intent_epoch < ?2 \
                 ORDER BY created_at ASC"
            ))?;
            let rows = stmt.query_map(params![owner_provider, current_epoch], row_to_intent)?;
            rows.collect()
        })
        .map_err(err)
    }

    fn list_pre_restart_sent_pending(
        &self,
        owner_provider: &str,
        new_epoch: i64,
    ) -> EffectStoreResult<Vec<EffectIntent>> {
        self.with_read(|conn| {
            // EXCLUDE intent_epoch = new_epoch: those were stamped on the NEW (post-restart)
            // generation by a fresh dispatch racing the reset → they are healthy in-flight work and
            // must NOT be demoted. Everything else sent_pending for this provider is pre-restart.
            let mut stmt = conn.prepare(&format!(
                "{SELECT_INTENT} WHERE owner_provider = ?1 AND status = 'sent_pending' AND intent_epoch != ?2 \
                 ORDER BY created_at ASC"
            ))?;
            let rows = stmt.query_map(params![owner_provider, new_epoch], row_to_intent)?;
            rows.collect()
        })
        .map_err(err)
    }

    fn list_intents_due_for_reconcile(
        &self,
        now: i64,
        limit: i64,
    ) -> EffectStoreResult<Vec<EffectIntent>> {
        self.with_read(|conn| {
            // FAIR QUOTAS across two classes that share this bounded pass, so NEITHER starves:
            //   - create_session: the SLOT RELEASE depends on a create being bound/failed, and a
            //     create has a bounded deadline → must make progress every pass.
            //   - finalization (notify_parent / abort_session / discover_orphan): these RESCHEDULE
            //     FOREVER toward a down provider (the task is already terminal), so a large
            //     create backlog must not block them, else terminal tasks never wake their parents /
            //     abort their children / reclaim leaked sessions.
            // A pure "create first within one LIMIT" ordering starves finalization when >limit creates
            // are due; a pure age order starves creates under a finalization backlog. Reserve a
            // minority of the pass for finalization (at least 1), give the rest to creates, and let
            // either class use the OTHER's unused budget (a second top-up query) so a pass is never
            // wasted when one class is empty. Each class is age-ordered within its budget.
            let fin_quota = (limit / 4).max(1);
            let create_budget = (limit - fin_quota).max(1);
            let mut creates = due_intents(
                conn,
                now,
                "effect_type = 'create_session'",
                create_budget,
                0,
            )?;
            // Finalization gets its reserved quota PLUS any create budget left unused this pass.
            let fin_limit = limit - creates.len() as i64;
            let mut fins = due_intents(conn, now, "effect_type != 'create_session'", fin_limit, 0)?;
            // If finalization underfilled its share, top up creates with the remainder (no wasted budget).
            let leftover = limit - creates.len() as i64 - fins.len() as i64;
            if leftover > 0 && creates.len() as i64 >= create_budget {
                let extra = due_intents(
                    conn,
                    now,
                    "effect_type = 'create_session'",
                    leftover,
                    create_budget,
                )?;
                creates.extend(extra);
            }
            creates.append(&mut fins);
            Ok(creates)
        })
        .map_err(err)
    }

    fn bump_reconcile(&self, effect_id: &str, next_reconcile_at: i64) -> EffectStoreResult<()> {
        self.with_conn(|conn| {
            // Guard on the UNSETTLED statuses (matching reschedule_reconcile): a concurrent settle
            // must not be re-armed into the due-query by a late bump. Benign without it (the
            // due-query filters status anyway), but keeps the two reschedulers consistent.
            conn.execute(
                "UPDATE effect_intent SET reconcile_attempts = reconcile_attempts + 1, next_reconcile_at = ?2 \
                  WHERE effect_id = ?1 AND status IN ('sent_pending', 'outcome_unknown')",
                params![effect_id, next_reconcile_at],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn reschedule_reconcile(
        &self,
        effect_id: &str,
        next_reconcile_at: i64,
    ) -> EffectStoreResult<()> {
        // Push next_reconcile_at WITHOUT advancing reconcile_attempts: for a NON-AUTHORITATIVE
        // read (an off-host reader that decided nothing), a same-host pass must re-read later, but
        // the read must NOT consume the bounded attempt/deadline budget: else repeated off-host
        // reads prematurely terminalize a create that a same-host read would have resolved.
        self.with_conn(|conn| {
            // Guard on the UNSETTLED statuses: a concurrent settle (to completed/terminal/
            // superseded/not_sent) must not be re-armed by a late reschedule overwriting its
            // next_reconcile_at: that would resurrect a settled intent into the due-query.
            conn.execute(
                "UPDATE effect_intent SET next_reconcile_at = ?2 \
                 WHERE effect_id = ?1 AND status IN ('sent_pending', 'outcome_unknown')",
                params![effect_id, next_reconcile_at],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn prune_settled_intents(&self, before: i64) -> EffectStoreResult<usize> {
        self.with_conn(|conn| {
            // Retain a settled `create_session` intent while EITHER:
            //   (1) its task is still NON-TERMINAL: it is the only durable record of the landed
            //       sessionId, used to adopt the live session on rehydrate (a crash between
            //       create-settle and bind); pruning early orphans the session + risks a
            //       re-dispatch double-spawn; OR
            //   (2) the create landed an UNBOUND orphan session whose abort has NOT yet settled:
            //       the create intent is the reaper's only evidence of the leaked host session, so
            //       pruning it before the abort-orphan intent is completed/terminal would strand the
            //       runner forever. This per-row guard makes prune correct INDEPENDENT of the
            //       reaper's pagination (a row beyond the reaper's page is still protected here).
            // A wake that settled WITHOUT delivery is never pruned: it is the only durable
            // evidence that a session missed a notification, and deleting it turns that fact into
            // silence (a reader then cannot tell it from a wake that never existed).
            // A permanently refused command stop also remains evidence: pruning it
            // would let a repeated cancel claim success without AFT confirming a stop.
            // All other settled intents (delivered notify/prompt, abort, or a fully-handled create)
            // prune. Each pruned row leaves a tombstone through the delete trigger, and tombstones
            // older than their own retention are dropped in the same transaction.
            let tx = conn.unchecked_transaction()?;
            let sql = format!("DELETE FROM effect_intent INDEXED BY effect_intent_prunable_settled_idx \
                 WHERE status IN ('completed','terminal','not_sent','superseded') \
                   AND settled_at IS NOT NULL AND settled_at < ?1 \
                   AND NOT {UNDELIVERED_WAKE_PREDICATE} \
                   AND NOT (effect_type = 'kill_worker_scope' AND status = 'terminal') \
                   AND NOT ( \
                     effect_type = 'create_session' AND task_id IS NOT NULL AND EXISTS ( \
                       SELECT 1 FROM manager_task t \
                       WHERE t.background_task_id = effect_intent.task_id \
                         AND t.recovery_state != 'terminal' \
                         AND t.task_state NOT IN ('completed','error','cancelled','interrupt') \
                     ) \
                   ) \
                    AND NOT ( \
                      effect_type = 'create_session' AND task_id IS NOT NULL \
                      AND (CASE WHEN json_valid(result_json) THEN json_extract(result_json, '$.sessionId') END) IS NOT NULL \
                      AND (CASE WHEN json_valid(result_json) THEN json_extract(result_json, '$.sessionId') END) != '' \
                      AND EXISTS ( \
                        SELECT 1 FROM manager_task t \
                        WHERE t.background_task_id = effect_intent.task_id \
                          AND (t.session_id IS NULL OR t.session_id = '' \
                               OR t.session_id != (CASE WHEN json_valid(effect_intent.result_json) THEN json_extract(effect_intent.result_json, '$.sessionId') END)) \
                      ) \
                      AND NOT EXISTS ( \
                        SELECT 1 FROM effect_intent a \
                        WHERE a.effect_id = 'abort-orphan-' || effect_intent.task_id || '-' || (CASE WHEN json_valid(effect_intent.result_json) THEN json_extract(effect_intent.result_json, '$.sessionId') END) \
                          AND a.status IN ('completed','terminal') \
                      ) \
                     )");
            let sql = crate::startup_indexes::SETTLED_INTENTS.sql(&tx, &sql)?;
            let n = tx.execute(&sql, params![before])?;
            tx.execute(
                "DELETE FROM effect_intent_tombstone WHERE settled_at < ?1",
                params![before.saturating_sub(EFFECT_INTENT_TOMBSTONE_RETENTION_MS)],
            )?;
            tx.commit()?;
            Ok(n)
        })
        .map_err(err)
    }

    fn count_intents(&self) -> EffectStoreResult<i64> {
        self.with_conn(|conn| {
            conn.query_row("SELECT COUNT(*) FROM effect_intent", [], |r| r.get(0))
        })
        .map_err(err)
    }

    fn count_unsettled_intents(&self) -> EffectStoreResult<UnsettledIntentCounts> {
        self.with_read(|conn| {
            // `patch_tool_metadata` only restores UI clickability. Every other effect type is
            // conservatively critical so a newly added liveness-sensitive effect cannot silently
            // disappear from domain health before this classifier is updated. A row an open
            // owner pause holds stays in the totals but is not critical: it waits on the resume.
            conn.query_row(
                &format!("SELECT \
                    COALESCE(SUM(CASE WHEN status = 'sent_pending' THEN 1 ELSE 0 END), 0), \
                    COALESCE(SUM(CASE WHEN status = 'outcome_unknown' THEN 1 ELSE 0 END), 0), \
                    COALESCE(SUM(CASE WHEN status = 'sent_pending' AND NOT COALESCE({pause}, 0) \
                                      AND effect_type != 'patch_tool_metadata' THEN 1 ELSE 0 END), 0), \
                    COALESCE(SUM(CASE WHEN status = 'outcome_unknown' AND NOT COALESCE({pause}, 0) \
                                      AND effect_type != 'patch_tool_metadata' THEN 1 ELSE 0 END), 0), \
                    COALESCE(SUM(CASE WHEN status = 'sent_pending' \
                                      AND effect_type = 'patch_tool_metadata' THEN 1 ELSE 0 END), 0), \
                    COALESCE(SUM(CASE WHEN status = 'outcome_unknown' \
                                      AND effect_type = 'patch_tool_metadata' THEN 1 ELSE 0 END), 0), \
                    COALESCE(SUM(CASE WHEN status = 'waiting_on_run' THEN 1 ELSE 0 END), 0) \
                 FROM effect_intent \
                  WHERE status IN ('sent_pending', 'outcome_unknown', 'waiting_on_run') \
                    AND NOT COALESCE({}, 0) \
                    AND NOT COALESCE({}, 0)",
                    crate::routing_wait::ACCOUNT_WAIT_HELD_CLAUSE,
                    crate::routing_wait::PROVIDER_RETRY_WITH_LIVE_ACCOUNT_REPROBE_CLAUSE,
                    pause = crate::worker_pause::pause_held_intent_clause()),
                [],
                |row| {
                    Ok(UnsettledIntentCounts {
                        sent_pending: row.get(0)?,
                        outcome_unknown: row.get(1)?,
                        sent_pending_critical: row.get(2)?,
                        outcome_unknown_critical: row.get(3)?,
                        sent_pending_cosmetic: row.get(4)?,
                        outcome_unknown_cosmetic: row.get(5)?,
                        waiting_on_run: row.get(6)?,
                    })
                },
            )
        })
        .map_err(err)
    }

    fn list_unsettled_critical_intents(
        &self,
    ) -> EffectStoreResult<Vec<UnsettledCriticalIntentRow>> {
        self.with_read(|conn| {
            // Same critical classifier as count_unsettled_intents: everything except the
            // cosmetic metadata backfills. Oldest first so the health surface renders the
            // longest-held row at the head.
            let mut stmt = conn.prepare(
                // A wake held for a host is reported separately (named, with its directory
                // and hold age), not as a delivery backlog: it is waiting on a host to exist,
                // and its own bound settles it. A row an open owner pause holds waits on the
                // resume instead.
                &format!(
                    "SELECT effect_id, status, created_at, reprobe_dispatched_at, \
                    CASE WHEN reprobe_dispatched_at IS NOT NULL THEN reprobe_dispatched_at \
                        WHEN json_valid(error_json) THEN \
                        CASE WHEN json_type(error_json, '$.routingWait') = 'object' \
                                  AND next_reconcile_at IS NOT NULL \
                             THEN MAX(created_at, next_reconcile_at) ELSE created_at END \
                        ELSE created_at END AS backlog_since FROM effect_intent \
                   WHERE status IN ('sent_pending', 'outcome_unknown') \
                   AND effect_type != 'patch_tool_metadata' \
                    AND owner_held_since IS NULL \
                    AND NOT COALESCE({}, 0) \
                    AND NOT COALESCE({}, 0) \
                    AND NOT COALESCE({pause}, 0) \
                  ORDER BY created_at ASC, effect_id ASC",
                    crate::routing_wait::ACCOUNT_WAIT_HELD_CLAUSE,
                    crate::routing_wait::PROVIDER_RETRY_WITH_LIVE_ACCOUNT_REPROBE_CLAUSE,
                    pause = crate::worker_pause::pause_held_intent_clause()
                ),
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })?;
            let mut intents = Vec::new();
            for row in rows {
                let (effect_id, status_text, created_at, reprobe_dispatched_at, backlog_since) =
                    row?;
                let status = EffectStatus::parse(&status_text).ok_or_else(|| {
                    rusqlite::Error::InvalidColumnType(
                        1,
                        status_text.clone(),
                        rusqlite::types::Type::Text,
                    )
                })?;
                intents.push(UnsettledCriticalIntentRow {
                    effect_id,
                    status,
                    created_at,
                    reprobe_dispatched_at,
                    backlog_since,
                });
            }
            Ok(intents)
        })
        .map_err(err)
    }

    fn count_recently_settled_intents(&self, since: i64) -> EffectStoreResult<i64> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM effect_intent WHERE settled_at IS NOT NULL AND settled_at >= ?1",
                params![since],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    fn settle_orphaned_terminal_intents(&self, now: i64) -> EffectStoreResult<Vec<String>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let mut stmt = tx.prepare(
                "SELECT effect_id FROM effect_intent
                 WHERE status = 'terminal' AND settled_at IS NULL
                 ORDER BY created_at, effect_id",
            )?;
            let effect_ids: Vec<String> = stmt
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(stmt);
            if !effect_ids.is_empty() {
                // Clear next_reconcile_at too: a due-list that ever widens past the unsettled
                // statuses must not find these rows re-armed.
                tx.execute(
                    "UPDATE effect_intent SET settled_at = ?1, next_reconcile_at = NULL
                     WHERE status = 'terminal' AND settled_at IS NULL",
                    params![now],
                )?;
            }
            tx.commit()?;
            Ok(effect_ids)
        })
        .map_err(err)
    }

    fn terminalize_exhausted_not_sent_intents(
        &self,
        max_attempts: i64,
        now: i64,
    ) -> EffectStoreResult<Vec<String>> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let mut stmt = tx.prepare(
                "SELECT effect_id FROM effect_intent
                 WHERE status = 'not_sent' AND settled_at IS NULL
                   AND reconcile_attempts >= ?1
                   AND next_reconcile_at IS NOT NULL AND next_reconcile_at <= ?2
                 ORDER BY created_at, effect_id",
            )?;
            let candidates: Vec<String> = stmt
                .query_map(params![max_attempts, now], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(stmt);
            // An attempt is only undelivered if its logical delivery is. When another attempt
            // carrying the same text has landed since this one was created, the parent has seen
            // it; when another is still being delivered, that one carries the text forward.
            // Either way this attempt is retired as superseded, naming the other, instead of
            // being reported as a wake nobody saw. Only rows still in flight count as carriers:
            // a `not_sent` row is being given up on here itself, and two such rows naming each
            // other would retire the delivery with no report at all.
            let mut effect_ids = Vec::with_capacity(candidates.len());
            for effect_id in candidates {
                let carrier: Option<(String, String)> = tx
                    .query_row(
                        &format!(
                            "SELECT sib.effect_id, CASE WHEN sib.status = 'completed' \
                               THEN 'delivered_as:' ELSE 'carried_by:' END \
                             FROM effect_intent me \
                             JOIN effect_intent sib ON {LOGICAL_DELIVERY_SIBLING_PREDICATE} \
                             WHERE me.effect_id = ?1 \
                               AND ((sib.status = 'completed' AND sib.settled_at >= me.created_at) \
                                    OR sib.status IN ('sent_pending','outcome_unknown')) \
                             ORDER BY sib.status = 'completed' DESC, sib.created_at ASC, sib.effect_id ASC \
                             LIMIT 1"
                        ),
                        params![effect_id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                match carrier {
                    Some((sibling, prefix)) => {
                        tx.execute(
                            "UPDATE effect_intent SET status = 'superseded', \
                             terminal_reason = ?2 || ?3, settled_at = ?4, next_reconcile_at = NULL \
                             WHERE effect_id = ?1 AND status = 'not_sent' AND settled_at IS NULL",
                            params![effect_id, prefix, sibling, now],
                        )?;
                    }
                    None => effect_ids.push(effect_id),
                }
            }
            for effect_id in &effect_ids {
                tx.execute(
                    // A wake that never left names the consequence (nobody saw it), matching the
                    // reconciler's give-up reason for wakes. Keep the original failure code
                    // beside that terminal reason so exhausted delivery classes stay countable.
                    "UPDATE effect_intent
                     SET status = 'terminal',
                         error_code = COALESCE(error_code, CASE WHEN effect_type IN ('notify_parent','renudge_parent','prompt_session')
                                      THEN 'undelivered_reconcile_exhausted' ELSE 'reconcile_exhausted' END),
                         terminal_reason = CASE WHEN effect_type IN ('notify_parent','renudge_parent','prompt_session')
                                      THEN 'undelivered_reconcile_exhausted' ELSE 'reconcile_exhausted' END,
                         settled_at = ?2,
                         next_reconcile_at = NULL
                     WHERE effect_id = ?1 AND status = 'not_sent' AND settled_at IS NULL",
                    params![effect_id, now],
                )?;
            }
            tx.commit()?;
            Ok(effect_ids)
        })
        .map_err(err)
    }
}

impl AlfonsoCoreStore {
    /// Every unsettled intent with a host-queued stamp, with the stamp. The
    /// health surface decides which stamps are still fresh. An unstamped attempt
    /// held back behind an older, stamped attempt of the same logical delivery
    /// is listed too, with the older one's stamp:
    /// it waits on the same running turn, and would otherwise read as a stuck
    /// delivery for as long as the older one stays queued.
    pub fn list_host_queued_intents(&self) -> EffectStoreResult<Vec<HostQueuedIntent>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT effect_id, host_queued_at AS queued_at, created_at, target_session FROM effect_intent \
                 WHERE host_queued_at IS NOT NULL AND status IN ('sent_pending','outcome_unknown') \
                 UNION ALL \
                 SELECT me.effect_id, MAX(sib.host_queued_at) AS queued_at, \
                    MIN(sib.created_at) AS created_at, me.target_session FROM effect_intent me \
                 JOIN effect_intent sib ON {LOGICAL_DELIVERY_SIBLING_PREDICATE} \
                 WHERE me.status IN ('sent_pending','outcome_unknown') AND me.host_queued_at IS NULL \
                   AND sib.status IN ('sent_pending','outcome_unknown') AND sib.host_queued_at IS NOT NULL \
                   AND (sib.created_at < me.created_at \
                        OR (sib.created_at = me.created_at AND sib.effect_id < me.effect_id)) \
                 GROUP BY me.effect_id \
                 ORDER BY queued_at ASC, effect_id ASC"
            ))?;
            let rows = stmt.query_map([], |row| {
                Ok(HostQueuedIntent {
                    effect_id: row.get(0)?,
                    queued_at: row.get(1)?,
                    created_at: row.get(2)?,
                    target_session: row.get(3)?,
                })
            })?;
            rows.collect()
        })
        .map_err(err)
    }

    /// Record that an unsettled wake is held because its owner is gone and no live host
    /// serves `directory`, and schedule its next successor check. The hold start is kept from
    /// the first mark, so the hold's bound runs from when the wake was first held. Returns that
    /// start, or `None` when the row is no longer unsettled.
    pub fn mark_owner_held(
        &self,
        effect_id: &str,
        directory: &str,
        now: i64,
        next_reconcile_at: i64,
    ) -> EffectStoreResult<Option<i64>> {
        self.with_conn(|conn| {
            conn.query_row(
                "UPDATE effect_intent \
                 SET owner_held_since = COALESCE(owner_held_since, ?3), \
                     owner_held_directory = ?2, next_reconcile_at = ?4 \
                 WHERE effect_id = ?1 AND status IN ('sent_pending','outcome_unknown') \
                 RETURNING owner_held_since",
                params![effect_id, directory, now, next_reconcile_at],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }

    /// Clear an owner hold once the wake's owner is usable again (re-homed or recovered).
    pub fn clear_owner_hold(&self, effect_id: &str) -> EffectStoreResult<()> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE effect_intent SET owner_held_since = NULL, owner_held_directory = NULL \
                 WHERE effect_id = ?1 AND owner_held_since IS NOT NULL",
                params![effect_id],
            )
            .map(|_| ())
        })
        .map_err(err)
    }

    /// Every unsettled wake currently held for a host, oldest hold first.
    pub fn list_owner_held_intents(&self) -> EffectStoreResult<Vec<OwnerHeldIntent>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT effect_id, effect_type, task_id, owner_held_directory, owner_held_since \
                 FROM effect_intent \
                 WHERE owner_held_since IS NOT NULL AND status IN ('sent_pending','outcome_unknown') \
                 ORDER BY owner_held_since ASC, effect_id ASC",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok(OwnerHeldIntent {
                    effect_id: row.get(0)?,
                    effect_type: row.get(1)?,
                    task_id: row.get(2)?,
                    directory: row.get::<_, Option<String>>(3)?.unwrap_or_default(),
                    held_since: row.get(4)?,
                })
            })?;
            rows.collect()
        })
        .map_err(err)
    }

    /// Wakes that settled without delivery at or after `settled_since`, oldest first. The
    /// recovery cadence reports each one; the window keeps that pass bounded because
    /// undelivered wakes are retained indefinitely.
    pub fn list_recent_undelivered_wakes(
        &self,
        settled_since: i64,
        limit: i64,
    ) -> EffectStoreResult<Vec<EffectIntent>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(&format!(
                "{SELECT_INTENT} WHERE {UNDELIVERED_WAKE_PREDICATE} \
                 AND settled_at IS NOT NULL AND settled_at >= ?1 \
                 ORDER BY settled_at ASC, effect_id ASC LIMIT ?2"
            ))?;
            let rows = stmt.query_map(params![settled_since, limit], row_to_intent)?;
            rows.collect()
        })
        .map_err(err)
    }
}

impl AlfonsoCoreStore {
    pub fn hold_room_prompt_for_quiet(
        &self,
        effect_id: &str,
        revision: i64,
        permitted_at: i64,
        now: i64,
    ) -> EffectStoreResult<()> {
        self.with_conn(|conn| {
            conn.execute("UPDATE effect_intent SET hold_reason='quiet_window', hold_policy_revision=?2, hold_recheck_at=?3 WHERE effect_id=?1 AND status IN ('sent_pending','outcome_unknown')",
                params![effect_id, revision, permitted_at.min(now.saturating_add(60 * 60_000))])?;
            Ok(())
        }).map_err(err)
    }
}

#[cfg(test)]
mod revival_prompt_tests;

#[cfg(test)]
mod worker_stall_activity_tests {
    use super::AlfonsoCoreStore;
    use serde_json::{json, Value};

    #[test]
    fn stall_quiet_window_is_vetoed_by_each_activity_source() {
        let now = 1_790_000_000_000i64;
        let quiet = 10 * 60_000;
        let payload = json!({"worker_stall":["no_progress"],"stall_watch":{
            "quiet_ms":quiet,"next":{"verdict":{"observedAt":now,"evidence":{}}}
        }});
        let signals = [
            json!({"lastWorkerActivityAt":now-1_000}),
            json!({"lastStreamActivityAt":now-1_000}),
            json!({"toolStartedAt":now-1_000}),
            json!({"lastCommit":{"at":now-1_000}}),
            json!({"lastFileChangeAt":now-1_000}),
        ];
        for signal in signals {
            let mut captured = payload.clone();
            captured["stall_watch"]["next"]["verdict"]["evidence"] = signal.clone();
            assert!(
                AlfonsoCoreStore::worker_stall_activity_resumed(&captured, &Value::Null, None, now),
                "{signal}"
            );
            let progress = json!({"stallWatch":{"verdict":{"evidence":signal}}});
            assert!(
                AlfonsoCoreStore::worker_stall_activity_resumed(&payload, &progress, None, now),
                "{progress}"
            );
        }
        for progress in [
            json!({"lastMessageAt":now+1_000}),
            json!({"lastToolAt":now+1_000}),
        ] {
            assert!(AlfonsoCoreStore::worker_stall_activity_resumed(
                &payload,
                &progress,
                None,
                now + 3_600_000
            ));
        }
        assert!(!AlfonsoCoreStore::worker_stall_activity_resumed(
            &payload,
            &json!({"lastMessageAt":now-quiet}),
            None,
            now
        ));
        assert!(!AlfonsoCoreStore::worker_stall_activity_resumed(
            &payload,
            &Value::Null,
            None,
            now
        ));
        let mut tool_only = payload;
        assert!(AlfonsoCoreStore::worker_stall_activity_resumed(
            &tool_only,
            &Value::Null,
            Some(now + 1_000),
            now + 3_600_000
        ));
        tool_only["worker_stall"] = json!(["tool_call"]);
        assert!(!AlfonsoCoreStore::worker_stall_activity_resumed(
            &tool_only,
            &json!({"lastToolAt":now}),
            None,
            now
        ));
    }
}

#[cfg(test)]
mod undelivered_wake_predicate_tests {
    /// The SQL predicate spells the wake types out; the reconciler's give-up reason and the
    /// reporting sweep use the Rust list. A type added to one and not the other would let an
    /// undelivered wake of that type be pruned or go unreported.
    #[test]
    fn predicate_names_exactly_the_wake_effect_types() {
        let listed = prefrontal_core::effects::WAKE_EFFECT_TYPES
            .iter()
            .map(|effect_type| format!("'{effect_type}'"))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            super::UNDELIVERED_WAKE_PREDICATE,
            format!("(effect_type IN ({listed}) AND status = 'terminal')")
        );
    }
}

#[cfg(test)]
mod ask_reminder_write_tests {
    use super::*;
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::RecordAskInput;

    fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
        let dir = crate::ScratchDir::new("ask-reminder-write");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "ask-reminder-write-test",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": "ask-write", "recipientKind": "parent_session",
            "askerSessionID": "child", "parentSessionID": "head",
            "question": "Continue?", "askedAt": 100,
        }))
        .unwrap();
        let ask = store.record(&input).unwrap();
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: "reminder-write".into(),
                    task_id: None,
                    effect_type: "renudge_parent".into(),
                    target_session: Some("head".into()),
                    owner_provider: "pi-plugin:head".into(),
                    intent_epoch: 0,
                    transport: Some("pi_plugin".into()),
                    payload_json: json!({
                        "parts": [{"type": "text", "text": "Continue?"}],
                        "ask_reminder": {"asks": [{
                            "ask_id": "ask-write", "question": "Continue?",
                            "revision": 1, "framing_key": ask_reminder_framing_key(&ask, 1),
                            "full": true,
                        }]},
                    })
                    .to_string(),
                    reconcile_deadline: None,
                },
                100,
            )
            .unwrap();
        (dir, store)
    }

    #[test]
    fn parent_ask_receipt_survives_head_delivery_health_removal() {
        for effect_type in ["renudge_parent", "notify_parent"] {
            let (_dir, store) = fixture();
            store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE effect_intent SET effect_type=?1 WHERE effect_id='reminder-write'",
                        [effect_type],
                    )
                })
                .unwrap();
            store
                .settle_intent("reminder-write", 0, &IntentOutcome::OutcomeUnknown, 200)
                .unwrap();
            assert_eq!(
                store
                    .ask_reminder_state("ask-write")
                    .unwrap()
                    .unwrap()
                    .parent_delivered_at,
                None
            );
            assert_eq!(
                store
                    .resolve_reconciled_intent(
                        "reminder-write",
                        &IntentOutcome::Completed {
                            result_json: "{}".into()
                        },
                        300,
                    )
                    .unwrap(),
                SettleOutcome::Applied
            );
            assert_eq!(
                store
                    .ask_reminder_state("ask-write")
                    .unwrap()
                    .unwrap()
                    .parent_delivered_at,
                Some(300)
            );
            assert_eq!(
                store
                    .settle_intent(
                        "reminder-write",
                        0,
                        &IntentOutcome::Completed {
                            result_json: "{}".into()
                        },
                        400,
                    )
                    .unwrap(),
                SettleOutcome::Lost
            );
            assert_eq!(
                store
                    .ask_reminder_state("ask-write")
                    .unwrap()
                    .unwrap()
                    .parent_delivered_at,
                Some(300)
            );
        }
    }

    #[test]
    fn historical_pi_busy_retry_survives_record_and_settlement() {
        let (_dir, store) = fixture();
        for effect_type in ["prompt_session", "notify_parent", "renudge_parent"] {
            let input = RecordIntentInput {
                effect_id: format!("busy-{effect_type}"),
                task_id: None,
                effect_type: effect_type.into(),
                target_session: Some("head".into()),
                owner_provider: "pi-plugin:head".into(),
                intent_epoch: 0,
                transport: Some("pi_plugin".into()),
                payload_json: "{}".into(),
                reconcile_deadline: None,
            };
            store.record_intent(&input, 100).unwrap();
            store
                .seed_legacy_pi_busy_retry(&input.effect_id, 1200)
                .unwrap();
            let RecordOutcome::InFlight(row) = store.record_intent(&input, 300).unwrap() else {
                panic!("a historical pending attempt must not be re-armed");
            };
            assert_eq!(row.status, EffectStatus::SentPending);
            assert_eq!(row.settled_at, None);
            assert_eq!(row.next_reconcile_at, Some(1200));
            let payload: Value = serde_json::from_str(&row.payload_json).unwrap();
            assert_eq!(payload["plugin_delivery_attempt"], 1);
            assert_eq!(payload["plugin_wait_for_idle"], true);
            store
                .settle_intent(&input.effect_id, 0, &IntentOutcome::OutcomeUnknown, 400)
                .unwrap();
            let row = store.get_intent(&input.effect_id).unwrap().unwrap();
            assert_eq!(row.status, EffectStatus::OutcomeUnknown);
            assert_eq!(
                serde_json::from_str::<Value>(&row.payload_json).unwrap(),
                payload
            );
        }
    }

    #[test]
    fn historical_pi_busy_answer_stays_terminal_on_duplicate_record() {
        let (_dir, store) = fixture();
        let id = "ask-answer-ask-write";
        store
            .seed_legacy_busy_ask_answer_intent(id, "child", 400)
            .unwrap();
        let input = RecordIntentInput {
            effect_id: id.into(),
            task_id: None,
            effect_type: "prompt_session".into(),
            target_session: Some("child".into()),
            owner_provider: "pi-plugin:child".into(),
            intent_epoch: 0,
            transport: Some("live_server".into()),
            payload_json: r#"{"text":"new render"}"#.into(),
            reconcile_deadline: None,
        };
        let RecordOutcome::AlreadySettled(row) = store.record_intent(&input, 500).unwrap() else {
            panic!("the earlier refusal is terminal, not a new intent");
        };
        assert_eq!(row.status, EffectStatus::Terminal);
        assert_eq!(row.error_code.as_deref(), Some("refused_precondition"));
        assert_eq!(row.error_json.as_deref(), Some(r#"{"reason":"not_idle"}"#));
        assert_eq!(row.settled_at, Some(400));
        assert_eq!(row.payload_json, "{}");
    }

    fn changes(store: &AlfonsoCoreStore) -> u64 {
        store.with_conn(|conn| Ok(conn.total_changes())).unwrap()
    }

    #[test]
    fn legacy_host_request_snapshot_survives_reopen_and_rearm() {
        let (dir, store) = fixture();
        let first = r#"{"effectId":"reminder-write","effectType":"renudge_parent","payload":{"parts":[{"type":"text","text":"age: 7m"}]}}"#;
        assert_eq!(store.host_effect_params("reminder-write").unwrap(), None);
        store
            .seed_legacy_host_request_snapshot("reminder-write", first)
            .unwrap();
        let later = first.replace("7m", "15m");
        let payload_before = store
            .get_intent("reminder-write")
            .unwrap()
            .unwrap()
            .payload_json;
        store
            .recheck_ask_reminder("reminder-write", 900_100, true, |_| {
                panic!("frozen host text must not render again")
            })
            .unwrap();
        let payload_after = store
            .get_intent("reminder-write")
            .unwrap()
            .unwrap()
            .payload_json;
        let before: Value = serde_json::from_str(&payload_before).unwrap();
        let after: Value = serde_json::from_str(&payload_after).unwrap();
        assert_eq!(
            before, after,
            "a frozen request keeps its original reminder payload"
        );
        drop(store);
        let reopened = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "ask-reminder-write-test",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        assert_eq!(
            reopened
                .host_effect_params("reminder-write")
                .unwrap()
                .as_deref(),
            Some(first)
        );
        reopened
            .supersede_intent("reminder-write", 900_200)
            .unwrap();
        reopened
            .record_intent(
                &RecordIntentInput {
                    effect_id: "reminder-write".into(),
                    task_id: None,
                    effect_type: "renudge_parent".into(),
                    target_session: Some("head".into()),
                    owner_provider: "new-provider".into(),
                    intent_epoch: 3,
                    transport: Some("live_server".into()),
                    payload_json: later.clone(),
                    reconcile_deadline: None,
                },
                900_300,
            )
            .unwrap();
        assert_eq!(
            reopened
                .host_effect_params("reminder-write")
                .unwrap()
                .as_deref(),
            Some(first)
        );
    }

    #[test]
    fn stable_ask_reminder_rechecks_do_not_write_before_or_after_release() {
        let (_dir, store) = fixture();
        let first = store
            .recheck_ask_reminder("reminder-write", 101, false, |_| {
                panic!("full text is current")
            })
            .unwrap();
        assert!(matches!(first, AskReminderRecheck::Pending(_)));
        // Normalizing legacy metadata may write once, but a held, unchanged
        // reminder must not keep generating WAL frames on every drain tick.
        let before = changes(&store);
        for now in 102..162 {
            let checked = store
                .recheck_ask_reminder_before_native_injection("reminder-write", now, |_| {
                    panic!("full text is current")
                })
                .unwrap();
            assert_eq!(checked, first);
        }
        assert_eq!(
            changes(&store),
            before,
            "unchanged held rechecks wrote rows"
        );
        store
            .seed_legacy_host_queued_intent("reminder-write", 170)
            .unwrap();
        let released = store
            .recheck_ask_reminder("reminder-write", 200, true, |_| {
                panic!("full text is current")
            })
            .unwrap();
        assert!(matches!(released, AskReminderRecheck::Pending(_)));
        assert_eq!(
            store
                .with_conn(|conn| conn.query_row::<Option<i64>, _, _>(
                    "SELECT host_queued_at FROM effect_intent WHERE effect_id='reminder-write'",
                    [],
                    |row| row.get(0)
                ))
                .unwrap(),
            None
        );
        store
            .seed_legacy_host_queued_intent("reminder-write", 201)
            .unwrap();
        let before = changes(&store);
        for now in 202..262 {
            let checked = store
                .recheck_ask_reminder("reminder-write", now, true, |_| {
                    panic!("full text is current")
                })
                .unwrap();
            assert_eq!(checked, released, "replay changed the first hand-off stamp");
        }
        assert_eq!(
            changes(&store),
            before,
            "unchanged released rechecks wrote rows"
        );
        assert_eq!(
            store
                .with_conn(|conn| conn.query_row::<Option<i64>, _, _>(
                    "SELECT host_queued_at FROM effect_intent WHERE effect_id='reminder-write'",
                    [],
                    |row| row.get(0)
                ))
                .unwrap(),
            Some(201)
        );
        let state = store
            .with_conn(|conn| crate::ask::ask_reminder_state_conn(conn, "ask-write"))
            .unwrap()
            .unwrap();
        assert_eq!(state.count, 1);
        assert_eq!(state.last_reminded_at, Some(200));
    }

    #[test]
    fn changed_ask_reminder_framing_and_resolution_still_write() {
        let (_dir, store) = fixture();
        store
            .recheck_ask_reminder("reminder-write", 200, true, |_| "Continue?".into())
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET question='Stop?' WHERE request_id='ask-write'",
                    [],
                )
            })
            .unwrap();
        let before = changes(&store);
        let checked = store
            .recheck_ask_reminder("reminder-write", 600_000, true, |_| "Stop?".into())
            .unwrap();
        let AskReminderRecheck::Pending(payload) = checked else {
            panic!("changed ask must remain pending")
        };
        assert_eq!(payload["parts"][0]["text"], "Stop?");
        assert_eq!(payload["ask_reminder"]["released_at"], 600_000);
        assert!(changes(&store) > before);
        let state = store
            .with_conn(|conn| crate::ask::ask_reminder_state_conn(conn, "ask-write"))
            .unwrap()
            .unwrap();
        // Editing decision framing resets the reminder policy counter before
        // the new framing earns its first hand-off.
        assert_eq!(state.count, 1);
        assert_eq!(state.last_reminded_at, Some(600_000));
        store.persist_answer("ask-write", "yes", 600_001).unwrap();
        assert_eq!(
            store
                .recheck_ask_reminder("reminder-write", 600_002, true, |_| panic!(
                    "answered ask cannot render"
                ))
                .unwrap(),
            AskReminderRecheck::Retired
        );
        assert_eq!(
            store.get_intent("reminder-write").unwrap().unwrap().status,
            EffectStatus::Superseded
        );
        assert_eq!(
            store
                .get_intent("reminder-write")
                .unwrap()
                .unwrap()
                .terminal_reason
                .as_deref(),
            Some(ASK_REMINDER_RESOLVED_REASON)
        );
    }
}
