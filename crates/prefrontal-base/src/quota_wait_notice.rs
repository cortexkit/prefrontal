use prefrontal_core::{
    consult::store::ConsultStore,
    manager::{store::ManagerStoreResult, task_record::ManagerTaskRecord, ManagerTaskStore},
};
use prefrontal_core_store::{user_notice::QuotaWait, AlfonsoCoreStore, CoreStoreError};
use serde_json::Value;
use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

use crate::routing_wait::{self, RoutingWait};

fn quota_reason(reason: &str) -> bool {
    !matches!(
        reason,
        routing_wait::CONCURRENCY_FULL | routing_wait::PAID_CHOICE
    ) && (routing_wait::account_refusal_code(reason)
        || matches!(
            reason,
            "quota_exhausted" | "accounts_blocked" | "account_selection_refused"
        ))
}

fn record_paid_choice(plans: &mut Option<BTreeSet<String>>, evidence: Option<&str>) {
    let plans = plans.get_or_insert_with(BTreeSet::new);
    if let Some(evidence) = evidence {
        plans.extend(crate::routing_cooldown::launch_wait_paid_plans(evidence));
    }
}

fn record_paid_choice_error(plans: &mut Option<BTreeSet<String>>, raw: &str) {
    let stored = parsed(raw);
    record_paid_choice(plans, stored["refusal"].as_str());
}

pub fn route(value: &Value) -> Option<String> {
    if let Some(route) = value.as_str() {
        return crate::llm_runner_consumer::service_items::capacity_from_route_key(route);
    }
    let provider = value
        .get("provider")
        .or_else(|| value.get("providerID"))
        .or_else(|| value.get("providerId"))?
        .as_str()?;
    let model = value
        .get("model")
        .or_else(|| value.get("modelID"))
        .or_else(|| value.get("modelId"))?
        .as_str()?;
    (!provider.is_empty() && !model.is_empty()).then(|| format!("{provider}/{model}"))
}

pub fn parsed(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap_or(Value::Null)
}

fn add(
    waits: &mut Vec<QuotaWait>,
    model: Option<String>,
    kind: &str,
    id: &str,
    since: i64,
    next: i64,
) {
    let (scope, model) = match model {
        Some(model) => (model.clone(), model),
        None => (
            format!("unselected:{kind}"),
            // Routing refused every route on quota, so no single model is to blame.
            "every allowed model".into(),
        ),
    };
    waits.push(QuotaWait {
        scope,
        model,
        kind: kind.into(),
        workload: id.into(),
        since,
        next_check: next,
    });
}

/// Whether a live task can hold a quota wait that this scan reports: a refused send kept in
/// its slot prompt, a held launch, a quota record naming a run, or a refused effect or an
/// account pause that names the task. The decision reads only the task's progress, so
/// every other task is skipped before its full record is read.
fn may_hold_quota_wait(task: &ManagerTaskRecord, named: &BTreeSet<String>) -> bool {
    if named.contains(&task.background_task_id) {
        return true;
    }
    let progress = parsed(task.progress_json.as_deref().unwrap_or("{}"));
    progress.get("masonAccountLaunchWait").is_some()
        || progress["brocaQuotaExhausted"]["run"].is_string()
        || progress["slot_prompt"]["refused_sends"]
            .as_array()
            .is_some_and(|sends| !sends.is_empty())
}

fn run_state(task: &ManagerTaskRecord) -> crate::llm_runner_consumer::LlmRunnerRunState {
    task.substrate_run_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default()
}

/// Read durable waits on the existing notice cadence. No process-local episode
/// state is needed, so a restarted core compares the same facts to the same keys.
pub async fn scan<T: Borrow<ManagerTaskRecord>>(
    store: &AlfonsoCoreStore,
    now: i64,
    read_tasks: impl Future<Output = ManagerStoreResult<Vec<T>>>,
) -> Result<(), CoreStoreError> {
    let inputs = store.quota_wait_inputs(quota_reason)?;
    let tasks = read_tasks
        .await
        .map_err(|e| CoreStoreError::new(e.to_string()))?;
    let named: BTreeSet<String> = inputs
        .effects
        .iter()
        .map(|effect| effect.0.clone())
        .chain(inputs.pauses.iter().map(|pause| pause.0.clone()))
        .collect();
    let mut waits = Vec::new();
    let mut paid_plans = None;
    for evidence in inputs.paid_launches {
        record_paid_choice(&mut paid_plans, evidence.as_deref());
    }
    let mut task_routes = BTreeMap::new();
    let mut task_records = BTreeMap::new();
    for projection in tasks.iter().map(Borrow::borrow) {
        if projection.finalized_at.is_some() || !may_hold_quota_wait(projection, &named) {
            continue;
        }
        let Some(task) = store
            .get_task(&projection.background_task_id)
            .map_err(|e| CoreStoreError::new(e.to_string()))?
        else {
            continue;
        };
        if task.finalized_at.is_some() {
            continue;
        }
        let id = &task.background_task_id;
        let admitted = routing_wait::mason_account_admitted_at(store, &task)?;
        let progress = parsed(task.progress_json.as_deref().unwrap_or("{}"));
        let model = crate::llm_runner_consumer::service_items::route_identity_for_task(&task)
            .map(|identity| identity.capacity_key)
            .or_else(|| route(&parsed(task.model_json.as_deref().unwrap_or("null"))));
        if let Some(queue) = crate::llm_runner_consumer::refused_send::read_slot_prompt(&task) {
            let state = run_state(&task);
            for send in queue.refused_sends {
                let observed = state
                    .last_send_refusal
                    .as_ref()
                    .filter(|r| r.send_id == send.recorded.send_id)
                    .map_or(send.first_refused_at, |r| r.at);
                if admitted.is_some_and(|at| at > observed)
                    || routing_wait::mason_account_continuation_obsolete(
                        &task,
                        &send.effect_id,
                        &send.recorded.request,
                    )
                {
                    continue;
                }
                let Some(wait) = send.refusal["code"].as_str().and_then(|code| {
                    routing_wait::refusal_account_wait(
                        code,
                        send.refusal.get("detail"),
                        send.first_refused_at,
                        0,
                    )
                }) else {
                    continue;
                };
                if quota_reason(&wait.reason) {
                    let frozen =
                        route(&send.recorded.request["account_route"]).or_else(|| model.clone());
                    add(
                        &mut waits,
                        frozen,
                        "mason",
                        id,
                        send.first_refused_at,
                        send.retry_at,
                    );
                }
            }
        }
        if let Some(held) = progress.get("masonAccountLaunchWait") {
            let since = held["since"].as_i64().unwrap_or(task.time_created);
            if admitted.is_none_or(|at| at <= since) {
                if let Ok(wait) = serde_json::from_value::<RoutingWait>(held["wait"].clone()) {
                    if quota_reason(&wait.reason) {
                        let held_model = wait
                            .pinned_route
                            .as_ref()
                            .and_then(|h| route(&Value::String(h.route.clone())))
                            .or_else(|| route(&held["params"]["routing"]["modelPin"]))
                            .or_else(|| route(&held["params"]["routing"]["routeKey"]));
                        add(&mut waits, held_model, "mason", id, since, wait.retry_at);
                    }
                }
            }
        }
        task_routes.insert(id.clone(), (model, admitted));
        task_records.insert(id.clone(), task);
    }
    for (id, effect, payload, error, since, next) in inputs.effects {
        let Some((model, admitted)) = task_routes.get(&id) else {
            continue;
        };
        let Some(task) = task_records.get(&id) else {
            continue;
        };
        let payload = parsed(&payload);
        if admitted.is_some_and(|at| at > since)
            || routing_wait::mason_account_continuation_obsolete(task, &effect, &payload)
        {
            continue;
        }
        if let Some(wait) = RoutingWait::from_error_json(Some(&error)) {
            if wait.reason == routing_wait::PAID_CHOICE {
                record_paid_choice_error(&mut paid_plans, &error);
                continue;
            }
            if !quota_reason(&wait.reason) {
                continue;
            }
            add(
                &mut waits,
                route(&payload["account_route"]).or_else(|| model.clone()),
                "mason",
                &id,
                since,
                next.unwrap_or(wait.retry_at),
            );
        }
    }
    for (id, task) in &task_records {
        if waits.iter().any(|w| w.kind == "mason" && w.workload == *id) {
            continue;
        }
        let progress = parsed(task.progress_json.as_deref().unwrap_or("{}"));
        let quota = &progress["brocaQuotaExhausted"];
        // The quota record in progress is written before the continuation
        // effect exists, so recovery can see the record alone. A record from an
        // older run is history, not a current wait.
        if quota["run"]
            .as_str()
            .is_none_or(|run| run_state(task).status_run_id() != Some(run))
        {
            continue;
        }
        if let Ok(wait) = serde_json::from_value::<RoutingWait>(quota["routingWait"].clone()) {
            if quota_reason(&wait.reason) {
                add(
                    &mut waits,
                    task_routes.get(id).and_then(|(model, _)| model.clone()),
                    "mason",
                    id,
                    task.time_updated,
                    wait.retry_at,
                );
            }
        }
    }
    for (id, since, paused, cause) in inputs.pauses {
        let cause = cause
            .strip_prefix("Paused automatically: no model account can take it (")
            .and_then(|rest| rest.split_once(").").map(|(cause, _)| cause))
            .unwrap_or(&cause);
        if !quota_reason(cause) {
            continue;
        }
        let Some(task) = task_records.get(&id) else {
            continue;
        };
        if routing_wait::mason_account_pause_obsolete(store, task) {
            continue;
        }
        if !waits.iter().any(|w| w.kind == "mason" && w.workload == id) {
            add(
                &mut waits,
                task_routes.get(&id).and_then(|(model, _)| model.clone()),
                "mason",
                &id,
                since,
                paused.saturating_add(routing_wait::ACCOUNT_WAIT_RECHECK_MS),
            );
        }
        for wait in waits
            .iter_mut()
            .filter(|w| w.kind == "mason" && w.workload == id)
        {
            wait.since = wait.since.min(since);
            wait.next_check = wait
                .next_check
                .min(paused.saturating_add(routing_wait::ACCOUNT_WAIT_RECHECK_MS));
        }
    }
    for (id, kind, raw, since, _scheduled_action) in inputs.consults {
        let Some(wait) = RoutingWait::from_error_json(Some(&raw)) else {
            continue;
        };
        if wait.reason == routing_wait::PAID_CHOICE {
            record_paid_choice_error(&mut paid_plans, &raw);
            continue;
        }
        if !quota_reason(&wait.reason) {
            continue;
        }
        let model = wait
            .pinned_route
            .as_ref()
            .and_then(|h| route(&Value::String(h.route.clone())));
        let since = wait
            .pinned_route
            .as_ref()
            .map_or(since, |h| h.started_at_ms);
        // routing_retry_at can wake core early to notify the owner, rather than
        // check whether an account can admit the request.
        add(&mut waits, model, &kind, &id, since, wait.retry_at);
    }
    for (id, kind) in inputs.attempts {
        let Some(attempt) = store
            .get_llm_attempt(&id)
            .map_err(|e| CoreStoreError::new(e.to_string()))?
        else {
            continue;
        };
        let Some(raw) = attempt.error_json.as_deref() else {
            continue;
        };
        let Some(wait) = RoutingWait::from_error_json(Some(raw)) else {
            continue;
        };
        if wait.reason == routing_wait::PAID_CHOICE {
            record_paid_choice_error(&mut paid_plans, raw);
            continue;
        }
        if !quota_reason(&wait.reason) {
            continue;
        }
        let model = crate::llm_runner_consumer::service_items::consult_route_identity(&attempt)
            .map(|(route, _)| route)
            .and_then(|r| route(&Value::String(r)));
        let since = wait
            .pinned_route
            .as_ref()
            .map_or(attempt.created_at, |h| h.started_at_ms);
        add(
            &mut waits,
            model,
            &kind,
            &attempt.consult_id,
            since,
            attempt.next_action_at,
        );
    }
    for head in inputs.heads {
        let model =
            route(&parsed(&head.plan_json)["model"]).or_else(|| route(&parsed(&head.model_json)));
        // Only the first check is stored. After it, Routing is asked again at least once in
        // this interval.
        let every = routing_wait::ACCOUNT_WAIT_RECHECK_MS;
        let next = if head.runner_pause || head.next_check > now {
            head.next_check
        } else {
            now.saturating_add(every - now.saturating_sub(head.next_check) % every)
        };
        add(&mut waits, model, "head", &head.agent_id, head.since, next);
    }
    store.reconcile_paid_choice_notice(paid_plans.as_ref(), now)?;
    store.reconcile_quota_wait_notices(&waits, now)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::RecordTaskInput;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use serde_json::json;

    #[tokio::test]
    async fn quota_scan_reads_full_records_only_for_tasks_that_can_hold_a_wait() {
        let scratch = ScratchDir::new("quota-scan-reads");
        let store = open_migrated_for_tests(&dev_descriptor(
            "quota-scan-reads",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let run = json!({"latest_run_id": "run", "retained": "x".repeat(4_096)}).to_string();
        for i in 0..5 {
            let id = format!("worker-{i}");
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: id.clone(),
                        task_state: Some("running".into()),
                        status_snapshot: "running".into(),
                        ..Default::default()
                    },
                    1,
                )
                .unwrap();
            store
                .set_task_substrate_run_json(&id, Some(&run), 2)
                .unwrap();
        }
        let parses = prefrontal_core_store::task_run_heartbeat::run_parses_on_this_thread;
        let before = parses();
        assert_eq!(store.list_non_terminal_tasks().unwrap().len(), 5);
        let listed = parses() - before;
        assert_eq!(listed, 5);
        let (census, _) = store.non_terminal_census(None).unwrap();
        let before = parses();
        scan(&store, 100, async {
            let (current, reads) = store.non_terminal_census(Some(census)).unwrap();
            assert_eq!(reads.reused, 5);
            Ok(current.tasks())
        })
        .await
        .unwrap();
        assert_eq!(
            parses() - before,
            0,
            "the scan refreshes the unchanged census and reads no task without a wait again"
        );
    }

    #[tokio::test]
    async fn paid_choice_notice_opens_without_a_delay_and_closes_after_the_last_wait() {
        let scratch = ScratchDir::new("paid-choice-notice");
        let store = open_migrated_for_tests(&dev_descriptor(
            "paid-choice-notice",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        prefrontal_core_store::agent_details_fixtures::seed(&store).unwrap();
        prefrontal_core_store::agent_details_fixtures::seed_running(&store).unwrap();
        let paid_refusal = |plan| {
            let mut refusal: cortexkit_role_routing::errors::Refusal = serde_json::from_str(
                include_str!("../../../test-vectors/route-paid-choice-v1/refused-job.json"),
            )
            .unwrap();
            refusal
                .detail
                .insert("paid_choice".into(), json!({"plans":[plan]}));
            crate::routing_cooldown::v1_select_refusal_error(&refusal)
        };
        let evidence = paid_refusal("example-ai");
        let wait = routing_wait::mason_selection_wait(&evidence, 320, 0).unwrap();
        store.with_board_write_for_test(|conn| conn.execute(
            "UPDATE manager_task SET session_id=NULL, progress_json=?1 WHERE background_task_id='bg_c_queued'",
            [json!({"masonAccountLaunchWait":{"since":320,"wait":wait,"params":{"_routing_launch_error":evidence}}}).to_string()],
        )).unwrap();
        let mut campaign: Value = serde_json::from_str(&wait.error_json()).unwrap();
        campaign["refusal"] = json!(paid_refusal("example-other"));
        store
            .defer_consult_routing(
                "ct_c_spec",
                Some(&campaign.to_string()),
                Some(wait.retry_at),
            )
            .unwrap();
        let notice = || {
            store
                .get_user_notice_by_key("system", "system", "paid-choice:work")
                .unwrap()
                .unwrap()
        };
        scan(&store, 321, async { store.list_non_terminal_tasks() })
            .await
            .unwrap();
        let opened = notice();
        assert_eq!(opened.created_at, 321);
        assert!(opened.resolved_at.is_none());
        let body = opened.body.as_deref().unwrap();
        assert!(
            body.contains("example-ai") && body.contains("example-other"),
            "{body}"
        );
        assert!(opened.words_json.is_some());

        let after_quota_threshold = 1_000_000;
        scan(&store, after_quota_threshold, async {
            store.list_non_terminal_tasks()
        })
        .await
        .unwrap();
        assert_eq!(notice().update_count, opened.update_count);
        let quota_notices: i64 = store
            .with_board_write_for_test(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM user_notice WHERE key GLOB 'quota-wait:*'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(quota_notices, 0);

        store.with_board_write_for_test(|conn| conn.execute(
            "UPDATE manager_task SET task_state='running',session_id='new-session',started_at=?1 WHERE background_task_id='bg_c_queued'",
            [after_quota_threshold],
        )).unwrap();
        scan(&store, after_quota_threshold + 1, async {
            store.list_non_terminal_tasks()
        })
        .await
        .unwrap();
        let still_waiting = notice();
        assert_eq!(still_waiting.id, opened.id);
        assert!(still_waiting.resolved_at.is_none());
        let body = still_waiting.body.as_deref().unwrap();
        assert!(
            body.contains("example-other") && !body.contains("example-ai"),
            "{body}"
        );
        store
            .defer_consult_routing("ct_c_spec", None, None)
            .unwrap();
        scan(&store, after_quota_threshold + 2, async {
            store.list_non_terminal_tasks()
        })
        .await
        .unwrap();
        assert_eq!(notice().resolved_at, Some(after_quota_threshold + 2));
    }

    #[test]
    fn every_wait_source_marks_its_task_for_a_full_read() {
        let task = |progress: Value| ManagerTaskRecord {
            background_task_id: "worker".into(),
            progress_json: Some(progress.to_string()),
            ..Default::default()
        };
        let none = BTreeSet::new();
        let named = BTreeSet::from(["worker".to_owned()]);
        assert!(!may_hold_quota_wait(
            &task(json!({"phase": "working"})),
            &none
        ));
        assert!(!may_hold_quota_wait(
            &task(json!({"slot_prompt": {"refused_sends": []}})),
            &none
        ));
        assert!(!may_hold_quota_wait(
            &task(json!({"brocaQuotaExhausted": {"routingWait": {}}})),
            &none
        ));
        assert!(may_hold_quota_wait(&task(json!({})), &named));
        assert!(may_hold_quota_wait(
            &task(json!({"masonAccountLaunchWait": {"since": 1}})),
            &none
        ));
        assert!(may_hold_quota_wait(
            &task(json!({"brocaQuotaExhausted": {"run": "run-1"}})),
            &none
        ));
        assert!(may_hold_quota_wait(
            &task(json!({"slot_prompt": {"refused_sends": [{"effect_id": "e"}]}})),
            &none
        ));
    }
}
