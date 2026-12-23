//! Store-only delivery decisions shared by direct handoff and harness rechecks.
use prefrontal_core::effects::types::EffectStatus;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::{
    effects::{completion_warning_text, reminder_ask_pending_conn, row_to_intent},
    AlfonsoCoreStore, UNDELIVERED_WAKE_NOTICE_PREFIX,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryCurrentness {
    Current,
    UnknownEffect,
    Withdrawn,
    Superseded,
    SessionGone,
}

pub(crate) enum DeliveryRecheck {
    Current,
    UnknownEffect,
    AskResolved,
    AskBackoff,
    CompletionStale {
        run_superseded: bool,
        warning: Option<CompletionWarning>,
    },
    WakeSuperseded,
}

pub(crate) struct CompletionWarning {
    pub warning: String,
    pub text: String,
    pub frozen_current: bool,
}

pub(crate) enum RecheckTarget<'a> {
    Intent(&'a str),
}
impl DeliveryRecheck {
    pub(crate) fn currentness(&self) -> DeliveryCurrentness {
        match self {
            Self::Current => DeliveryCurrentness::Current,
            Self::CompletionStale {
                warning: Some(warning),
                ..
            } if warning.frozen_current => DeliveryCurrentness::Current,
            Self::UnknownEffect => DeliveryCurrentness::UnknownEffect,
            Self::AskResolved | Self::AskBackoff => DeliveryCurrentness::Withdrawn,
            Self::CompletionStale { .. } | Self::WakeSuperseded => DeliveryCurrentness::Superseded,
        }
    }
}

/// A launch refusal describes a worker that never ran. It stops being actionable
/// once a later execution has started, not merely when the owner queues a retry.
pub(crate) fn launch_refusal_superseded_conn(
    conn: &Connection,
    task_id: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (
           SELECT 1 FROM manager_task refused
           JOIN work_item_executions source ON source.background_task_id=refused.background_task_id
           JOIN work_item_executions newer ON newer.work_item_id=source.work_item_id
           JOIN manager_task started ON started.background_task_id=newer.background_task_id
           WHERE refused.background_task_id=?1 AND refused.terminal_reason='routing_launch_refused'
             AND source.adoption_state IS NULL AND newer.adoption_state IS NULL
             AND (newer.created_at,newer.id) > (source.created_at,source.id)
             AND started.started_at IS NOT NULL)",
        [task_id],
        |row| row.get(0),
    )
}

// The direct path may still render a reminder or preserve an unseen warning. This
// decision only reads the source facts; its callers own those existing writes.
// New effects do not store frozen params; these checks honor snapshots written by earlier releases.
pub(crate) fn delivery_recheck_conn(
    conn: &Connection,
    target: RecheckTarget<'_>,
    now: i64,
    ignore_backoff: bool,
) -> rusqlite::Result<DeliveryRecheck> {
    let effect_id = match target {
        RecheckTarget::Intent(id) => id,
    };
    let intent = conn
        .query_row(
            "SELECT * FROM effect_intent WHERE effect_id=?1",
            [effect_id],
            row_to_intent,
        )
        .optional()?;
    let Some(intent) = intent else {
        return Ok(DeliveryRecheck::UnknownEffect);
    };
    let payload: Value = serde_json::from_str(&intent.payload_json).unwrap_or(Value::Null);
    if intent.effect_type == "renudge_parent" {
        if let Some(asks) = payload
            .pointer("/ask_reminder/asks")
            .and_then(Value::as_array)
        {
            if !matches!(
                intent.status,
                EffectStatus::SentPending | EffectStatus::OutcomeUnknown
            ) && !(intent.status == EffectStatus::NotSent && intent.settled_at.is_none())
            {
                return Ok(DeliveryRecheck::AskResolved);
            }
            let frozen: bool = conn.query_row(
                "SELECT host_effect_params_json IS NOT NULL FROM effect_intent WHERE effect_id=?1",
                [effect_id],
                |r| r.get(0),
            )?;
            let released = payload
                .pointer("/ask_reminder/released_at")
                .and_then(Value::as_i64)
                .is_some();
            let mut backed_off = false;
            for named in asks {
                let Some(id) = named.get("ask_id").and_then(Value::as_str) else {
                    continue;
                };
                if !reminder_ask_pending_conn(conn, id, intent.target_session.as_deref())? {
                    continue;
                }
                if frozen || ignore_backoff {
                    return Ok(DeliveryRecheck::Current);
                }
                let ask = crate::ask::get_ask_conn(conn, id)?.unwrap();
                let state = crate::ask::ask_reminder_state_conn(conn, id)?.unwrap();
                let same_release = released
                    && state.count > 0
                    && named["framing_key"].as_str()
                        == Some(&crate::ask_reminder_framing_key(&ask, state.revision));
                if same_release || state.is_due(&ask, now) {
                    return Ok(DeliveryRecheck::Current);
                }
                backed_off = true;
            }
            return Ok(if backed_off {
                DeliveryRecheck::AskBackoff
            } else {
                DeliveryRecheck::AskResolved
            });
        }
    }
    if intent.effect_type == "notify_parent" {
        if let Some(task_id) = intent.task_id.as_deref() {
            let source_id = effect_id
                .strip_prefix(UNDELIVERED_WAKE_NOTICE_PREFIX)
                .unwrap_or(effect_id);
            let run = source_id
                .strip_prefix(&format!("notify-{task_id}-r"))
                .and_then(|run| run.parse::<i64>().ok());
            if run.is_some() || source_id == format!("notify-{task_id}") {
                let anchor: Option<i64> = conn.query_row("SELECT COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?1", [task_id], |r| r.get(0)).optional()?;
                let run_superseded = run.zip(anchor).is_some_and(|(run, anchor)| run != anchor);
                if launch_refusal_superseded_conn(conn, task_id)? {
                    return Ok(DeliveryRecheck::CompletionStale {
                        run_superseded,
                        warning: None,
                    });
                }
                let resolved_item: Option<(String, String)> = conn.query_row(
                    "SELECT item.id, CASE WHEN item.status='done' THEN 'settled' ELSE 'recovered' END
                     FROM work_item_executions source JOIN work_items item ON item.id=source.work_item_id
                     WHERE source.background_task_id=?1 AND source.adoption_state IS NULL
                       AND (item.status='done' OR EXISTS (
                         SELECT 1 FROM work_item_executions newer
                         JOIN manager_task task ON task.background_task_id=newer.background_task_id
                         WHERE newer.work_item_id=source.work_item_id AND newer.adoption_state IS NULL
                           AND newer.created_at > source.created_at AND task.task_state='completed')) LIMIT 1",
                    [task_id], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
                if run_superseded || resolved_item.is_some() {
                    let mut warning = None;
                    if !run_superseded {
                        let original = if source_id != effect_id {
                            conn.query_row(
                                "SELECT payload_json FROM effect_intent WHERE effect_id=?1",
                                [source_id],
                                |r| r.get::<_, String>(0),
                            )
                            .optional()?
                            .or_else(|| {
                                payload
                                    .get("undelivered_source_payload")
                                    .map(Value::to_string)
                            })
                        } else {
                            Some(intent.payload_json.clone())
                        };
                        let completed: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id IN (?1,?2) AND status='completed')", params![effect_id, source_id], |r| r.get(0))?;
                        if !completed {
                            if let Some(warning_text) =
                                original.as_deref().and_then(completion_warning_text)
                            {
                                let (item_id, resolution) = resolved_item.as_ref().unwrap();
                                let text = format!("<system-reminder>\nWork item {item_id} is {resolution}; no outcome re-check is needed for {task_id}.\nUnseen warning from that attempt:\n{warning_text}\n</system-reminder>");
                                let frozen: Option<String> = conn.query_row("SELECT host_effect_params_json FROM effect_intent WHERE effect_id=?1", [effect_id], |r| r.get(0))?;
                                // A held body cannot be rewritten. An outstanding warning
                                // permits it only if the frozen host text already contains
                                // the current settlement, not the old completion advice.
                                let frozen_current = frozen
                                    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                                    .and_then(|params| {
                                        params
                                            .get("payload")
                                            .and_then(crate::harness_delivery::payload_text)
                                    })
                                    .is_some_and(|frozen_text| frozen_text == text);
                                warning = Some(CompletionWarning {
                                    warning: warning_text,
                                    text,
                                    frozen_current,
                                });
                            }
                        }
                    }
                    return Ok(DeliveryRecheck::CompletionStale {
                        run_superseded,
                        warning,
                    });
                }
            }
        }
    }
    let mut fires = conn.prepare("SELECT fire_id FROM wake_fire WHERE effect_id=?1")?;
    let ids = fires
        .query_map([effect_id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut superseded = false;
    for id in ids {
        superseded |= wake_fire_superseded_conn(conn, &id)?;
    }
    Ok(if superseded {
        DeliveryRecheck::WakeSuperseded
    } else {
        DeliveryRecheck::Current
    })
}

pub(crate) fn wake_fire_superseded_conn(
    conn: &Connection,
    fire_id: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM wake_fire WHERE fire_id=?1 AND superseded_at IS NOT NULL)",
        [fire_id],
        |r| r.get(0),
    )
}

impl AlfonsoCoreStore {
    pub fn delivery_still_current(
        &self,
        effect_id: &str,
        session: &str,
        now: i64,
    ) -> Result<DeliveryCurrentness, String> {
        self.with_read(|conn| {
            let decision = delivery_recheck_conn(conn, RecheckTarget::Intent(effect_id), now, false)?.currentness();
            if decision == DeliveryCurrentness::UnknownEffect {
                let retained: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM effect_intent_tombstone WHERE effect_id=?1)", [effect_id], |r| r.get(0))?;
                return Ok(if retained { DeliveryCurrentness::Withdrawn } else { decision });
            }
            if decision != DeliveryCurrentness::Current { return Ok(decision) }
            let (target, status, settled, callback): (Option<String>, String, Option<i64>, bool) = conn.query_row("SELECT target_session,status,settled_at,harness_callback_checkpoint IS NOT NULL FROM effect_intent WHERE effect_id=?1", [effect_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
            if target.as_deref() != Some(session) { return Ok(DeliveryCurrentness::SessionGone) }
            if status == "superseded" { return Ok(DeliveryCurrentness::Superseded) }
            if callback || settled.is_some() || !matches!(status.as_str(), "sent_pending" | "not_sent" | "outcome_unknown") { return Ok(DeliveryCurrentness::Withdrawn) }
            Ok(decision)
        }).map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests;
