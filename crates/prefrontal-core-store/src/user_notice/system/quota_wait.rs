use super::*;
use crate::runner_head::RunnerHeadObservation;
use std::collections::{BTreeMap, BTreeSet};

/// One durable wait, before coalescing multiple requests from the same workload.
pub struct QuotaWait {
    /// A model route, or a consumer-specific `unselected:` bucket without a route.
    pub scope: String,
    pub model: String,
    pub kind: String,
    pub workload: String,
    pub since: i64,
    pub next_check: i64,
}

/// Raw durable evidence. Core interprets refusal codes with its routing helpers.
#[derive(Default)]
pub struct QuotaWaitInputs {
    /// One selection refusal per pending launch that needs a paid plan decision.
    pub paid_launches: Vec<Option<String>>,
    /// Consult id, kind, wait JSON, phase timestamp, scheduled routing action.
    pub consults: Vec<(String, String, String, i64, Option<i64>)>,
    pub attempts: Vec<(String, String)>,
    /// Task id, effect id, payload, error, creation time, scheduled action.
    pub effects: Vec<(String, String, String, String, i64, Option<i64>)>,
    pub heads: Vec<QuotaHeadWait>,
    /// Task id, original wait start, automatic pause time, and pause cause.
    pub pauses: Vec<(String, i64, i64, String)>,
}

pub struct QuotaHeadWait {
    pub agent_id: String,
    pub plan_json: String,
    pub model_json: String,
    pub since: i64,
    pub next_check: i64,
    pub runner_pause: bool,
}

fn key(scope: &str) -> String {
    // Route names contain slashes and can exceed the public notice key limit.
    SystemNoticePrefix::QuotaWait.key(blake3::hash(scope.as_bytes()).to_hex().as_str())
}

const PAID_LAUNCH_WAIT_SQL: &str = concat!(
    include_str!("../../routing_launch_wait_candidates.sql"),
    "SELECT CASE WHEN json_type(t.progress_json,'$.masonAccountLaunchWait.params._routing_launch_error')='text'
       THEN json_extract(t.progress_json,'$.masonAccountLaunchWait.params._routing_launch_error') END
     FROM routing_launch_waits w CROSS JOIN manager_task t USING(background_task_id)
     WHERE w.reason='paid_choice'"
);

impl AlfonsoCoreStore {
    pub fn quota_wait_inputs(
        &self,
        is_quota_reason: impl Fn(&str) -> bool,
    ) -> Result<QuotaWaitInputs, CoreStoreError> {
        self.with_read(|conn| {
            let mut inputs = QuotaWaitInputs::default();
            let mut q = conn.prepare_cached(PAID_LAUNCH_WAIT_SQL)?;
            inputs.paid_launches = q.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
            let mut q = conn.prepare("SELECT consult_id,consult_kind,routing_wait_json,updated_at,routing_retry_at
                FROM consult WHERE phase NOT IN ('done','failed','superseded') AND routing_wait_json IS NOT NULL")?;
            inputs.consults = q.query_map([], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?.collect::<rusqlite::Result<_>>()?;
            let mut q = conn.prepare("SELECT a.attempt_id,c.consult_kind FROM llm_attempt a JOIN consult c USING(consult_id)
                WHERE a.state='prepared' AND a.error_json IS NOT NULL AND c.phase NOT IN ('done','failed','superseded')
                AND a.phase=c.phase AND a.round=c.round AND a.phase_epoch=c.phase_epoch")?;
            inputs.attempts = q.query_map([], |r| Ok((r.get(0)?,r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
            let mut q = conn.prepare("SELECT e.task_id,e.effect_id,e.payload_json,e.error_json,e.created_at,e.next_reconcile_at
                FROM effect_intent e JOIN manager_task t ON t.background_task_id=e.task_id
                WHERE e.status IN ('sent_pending','outcome_unknown') AND e.error_json IS NOT NULL
                AND t.finalized_at IS NULL AND t.recovery_state!='terminal' AND t.task_state IN ('pending','starting','running')")?;
            inputs.effects = q.query_map([], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))?.collect::<rusqlite::Result<_>>()?;
            inputs.heads = quota_head_waits(conn, is_quota_reason)?;
            let mut q = conn.prepare("SELECT p.background_task_id,COALESCE(p.reminder_since,p.paused_at),p.paused_at,
                COALESCE(json_extract(t.progress_json,'$.masonAccountPauseCause'),p.reason)
                FROM manager_task_pause p JOIN manager_task t USING(background_task_id)
                WHERE p.resumed_at IS NULL AND json_valid(t.progress_json)
                AND json_extract(t.progress_json,'$.masonAccountPauseAt')=p.paused_at")?;
            inputs.pauses = q.query_map([], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?.collect::<rusqlite::Result<_>>()?;
            Ok(inputs)
        })
    }

    pub fn reconcile_paid_choice_notice(
        &self,
        plans: Option<&BTreeSet<String>>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let key = SystemNoticePrefix::PaidChoice.key("work");
        let notice = plans.map(|plans| {
            WorkWaitsForPaidChoice {
                plans: (!plans.is_empty()).then(|| Names::new(plans, plans.len())),
            }
            .content()
        });
        let Some(filled) = notice else {
            return self.with_conn(|conn| close_condition(conn, &key, now));
        };
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            match get_by_key_conn(&tx, "system", "system", &key)?
                .filter(|row| row.resolved_at.is_none())
            {
                Some(mut row) => {
                    // Keep the condition open if the person dismisses it; only
                    // the plan list changes when another wait starts or ends.
                    if row.title != filled.title
                        || row.body != filled.body
                        || row.words_json != filled.words_json
                    {
                        row.title = filled.title;
                        row.body = filled.body;
                        row.words_json = filled.words_json;
                        row.updated_at = now;
                        row.update_count += 1;
                        save_conn(&tx, &row)?;
                    }
                }
                None => {
                    reconcile_conn(&tx, &key, None, true, &filled, now)?;
                }
            }
            tx.commit()?;
            Ok(())
        })
    }

    /// Reconcile a complete successful scan. Open conditions survive dismissal,
    /// expiry and process restarts; only an empty group resolves their notice.
    pub fn reconcile_quota_wait_notices(
        &self,
        waits: &[QuotaWait],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let mut groups: BTreeMap<String, Vec<&QuotaWait>> = BTreeMap::new();
        for wait in waits {
            groups.entry(key(&wait.scope)).or_default().push(wait);
        }
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let mut q = tx.prepare(
                "SELECT key FROM user_notice WHERE sender_kind='system' AND sender_id='system'
                AND key GLOB 'quota-wait:*' AND resolved_at IS NULL",
            )?;
            let open = q
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(q);
            for old in open {
                if !groups.contains_key(&old) {
                    close_condition(&tx, &old, now)?;
                }
            }
            for (key, group) in groups {
                let since = group.iter().map(|w| w.since).min().unwrap();
                let previous = get_by_key_conn(&tx, "system", "system", &key)?;
                let open = previous
                    .as_ref()
                    .is_some_and(|row| row.resolved_at.is_none());
                if !open && now.saturating_sub(since) < 15 * 60_000 {
                    continue;
                }
                let mut kinds: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
                for wait in &group {
                    kinds.entry(&wait.kind).or_default().insert(&wait.workload);
                }
                let count = kinds.values().map(BTreeSet::len).sum::<usize>() as u64;
                let next = group.iter().map(|w| w.next_check).min().unwrap();
                // Minute precision keeps the notice text stable between rechecks, so an
                // unchanged wait doesn't rewrite the row every pass.
                let wait = RoomWait {
                    count,
                    since: nonnegative(since),
                    next: nonnegative(next),
                    now,
                };
                let filled = if group[0].scope.starts_with("unselected:") {
                    WorkWaitsForAnyRoom(wait).content()
                } else {
                    WorkWaitsForRoom {
                        model: Thing::new(&group[0].scope, &group[0].model),
                        wait,
                    }
                    .content()
                };
                if let Some(mut row) = previous.filter(|_| open) {
                    if row.title != filled.title || row.body != filled.body {
                        row.title = filled.title;
                        row.body = filled.body;
                        row.words_json = filled.words_json;
                        row.updated_at = now;
                        row.update_count += 1;
                        save_conn(&tx, &row)?;
                    }
                } else {
                    reconcile_conn(&tx, &key, None, true, &filled, now)?;
                }
            }
            tx.commit()?;
            Ok(())
        })
    }
}

fn quota_head_waits(
    conn: &rusqlite::Connection,
    is_quota_reason: impl Fn(&str) -> bool,
) -> rusqlite::Result<Vec<QuotaHeadWait>> {
    let mut candidates = conn.prepare_cached(
        "SELECT b.agent_id,o.observation_json
         FROM runner_head_binding b INDEXED BY runner_head_binding_narrow
         JOIN agent a USING(agent_id) JOIN runner_head_observation o USING(agent_id)
         WHERE a.terminal_reason IS NULL AND a.residence_state='live' AND a.residence_harness=b.harness
           AND json_extract(a.residence_address_json,'$.session')=b.native_session",
    )?;
    let mut rows = candidates.query([])?;
    let mut plan = conn
        .prepare_cached("SELECT plan_json,model_json FROM runner_head_binding WHERE agent_id=?1")?;
    let mut waits = Vec::new();
    while let Some(row) = rows.next()? {
        let raw: String = row.get(1)?;
        let Ok(reading) = serde_json::from_str::<RunnerHeadObservation>(&raw) else {
            continue;
        };
        let (since, next_check, runner_pause) = if let Some(pause) = reading.paused_run {
            let Some(next) = pause
                .next_ms
                .filter(|_| pause.waiting_send.is_none() && pause.is_account_limit())
            else {
                continue;
            };
            (pause.since_ms, next, true)
        } else {
            let (Some(wait), Some(since)) =
                (reading.account_wait_continuation, reading.last_turn_end_ms)
            else {
                continue;
            };
            if !is_quota_reason(&wait.provider_code)
                || reading
                    .latest_started_run
                    .is_some_and(|run| run != wait.run_id)
            {
                continue;
            }
            (since, wait.due_at_ms, false)
        };
        // The observation and the binding are read from the same snapshot.
        let agent_id: String = row.get(0)?;
        let (plan_json, model_json) =
            plan.query_row([&agent_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
        waits.push(QuotaHeadWait {
            agent_id,
            plan_json,
            model_json,
            since,
            next_check,
            runner_pause,
        });
    }
    Ok(waits)
}

#[cfg(test)]
mod tests;
