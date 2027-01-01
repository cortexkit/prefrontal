use super::run_failure::RunFailure;
#[cfg(any(test, feature = "test-support"))]
use crate::clock::now_ms;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::service_items::route_identity_for_task;
use crate::llm_runner_consumer::service_items::routing_select_input;
use crate::llm_runner_consumer::service_items::task_route_completion;
use crate::llm_runner_consumer::spend_limit::{
    worker_restriction, worker_send_declined, worker_send_refuses_at_limit, SpendLimitEvidence,
    SpendRestriction, DECLINED_WORKER, SPEND_LIMIT_DECLINED, WORKER_RESTRICTION,
};
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
#[cfg(any(test, feature = "test-support"))]
use crate::reconcile_driver::apply_action;
use crate::routing_wire::RouteOutcome;
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry;
use crate::task_lifecycle::broca_resume::broca_admission_refusal;
use crate::task_lifecycle::broca_resume::broca_interrupt_resume_state;
use crate::task_lifecycle::broca_resume::BrocaResumeCause;
use crate::task_lifecycle::broca_resume::BROCA_ADMISSION_REFUSAL_KIND;
use crate::task_lifecycle::broca_resume::BROCA_INTERRUPT_RESUME_KEY;
use crate::task_lifecycle::pinned_quota::PinnedQuotaStop;
use crate::task_lifecycle::retry_messages::earlier_messages;
use crate::task_lifecycle::work_delivery_items::remaining_reply_budget;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_delivery_items::PromptGuard;
use crate::task_lifecycle::work_delivery_items::PromptSessionStatus;
use crate::task_lifecycle::work_launch_items::is_revival_account_refusal;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::deterministic_work_execution_task_id;
use crate::task_lifecycle::work_prompt_items::task_session_directory;
use crate::task_lifecycle::work_prompt_items::PromptDeliveryDisposition;
use crate::task_lifecycle::work_recovery_items::broca_billing_wall_last_error;
use crate::task_lifecycle::work_recovery_items::broca_quota_last_error;
use crate::task_lifecycle::work_recovery_items::broca_quota_record;
use crate::task_lifecycle::work_recovery_items::classify_retryable_session_error;
use crate::task_lifecycle::work_recovery_items::model_resolution_reselect_attempts;
use crate::task_lifecycle::work_recovery_items::route_switch_left_run;
use crate::task_lifecycle::work_recovery_items::route_switches;
use crate::task_lifecycle::work_recovery_items::session_error_auto_resume_state;
use crate::task_lifecycle::work_recovery_items::worker_executed_tool_call;
use crate::task_lifecycle::work_recovery_items::BrocaSessionErrorOutcome;
use crate::task_lifecycle::work_recovery_items::LaunchRouteRefusal;
use crate::task_lifecycle::work_recovery_items::RetryableSessionErrorClass;
use crate::task_lifecycle::work_recovery_items::BILLING_WALL_CONTINUATION_PROMPT;
use crate::task_lifecycle::work_recovery_items::BILLING_WALL_EXCLUSION_CODE;
use crate::task_lifecycle::work_recovery_items::BILLING_WALL_REPROBE_SECS;
use crate::task_lifecycle::work_recovery_items::BROCA_BILLING_WALL_KEY;
use crate::task_lifecycle::work_recovery_items::BROCA_QUOTA_EXHAUSTED_KEY;
use crate::task_lifecycle::work_recovery_items::MODEL_RESOLUTION_RESELECT_MAX;
use crate::task_lifecycle::work_recovery_items::QUOTA_EXHAUSTED_CONTINUATION_PROMPT;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_session_items::broca_policy_refusal;
use crate::task_lifecycle::work_session_items::task_model_provider;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::route_decision_id_for_task;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_run_state::worker_substrate;
use crate::worker_liveness::service_items::newest_assistant_message;
use crate::worker_liveness::service_items::worker_nudge_payload;
use crate::worktree::task_checkout::parse_worktree;
#[cfg(any(test, feature = "test-support"))]
use prefrontal_core::effects::decide_reconcile;
use prefrontal_core::effects::types::EffectIntent;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::effects::types::RecordIntentInput;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::effects::ReconcileBackoff;
use prefrontal_core::manager::is_substrate_owner;
use prefrontal_core::manager::runner_causes::RunnerCauses;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::TaskHold;
use serde_json::json;
use serde_json::Value;
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

#[path = "service_spend_move.rs"]
mod service_spend_move;
pub(crate) use service_spend_move::waits_at_spend_limit;

const SPEND_LIMIT_MOVE: &str = "spend_limit_reached";

impl WorkService {
    pub fn queue_worker_model_move(&self, task: &ManagerTaskRecord, now: i64) -> bool {
        if worker_send_declined(&parse_llm_runner_run_state(task)) {
            return false;
        }
        self.queue_spend_refused_send(task, now) || self.queue_quota_model_move(task, now)
    }

    pub async fn stop_declined_worker_send(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> bool {
        if !matches!(task.task_state.as_deref(), Some("starting" | "running"))
            || !worker_send_declined(&parse_llm_runner_run_state(task))
        {
            return false;
        }
        let Some(session) = task.session_id.as_deref() else {
            return false;
        };
        self.terminalize_session(
            ports,
            session,
            TaskTransitionEvent::SessionError,
            SPEND_LIMIT_DECLINED,
            Some(DECLINED_WORKER.into()),
        )
        .await;
        true
    }

    pub(crate) async fn stop_declined_worker_run(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session: &str,
        snapshot: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
    ) -> Option<bool> {
        let state = parse_llm_runner_run_state(task);
        if snapshot
            .run_id
            .as_deref()
            .is_none_or(|run| Some(run) != state.status_run_id())
            || !matches!(
                snapshot
                    .state
                    .map(|run_state| SpendLimitEvidence::from_run_end(
                        run_state,
                        snapshot.error.as_ref()
                    )),
                Some(SpendLimitEvidence::Declined { .. })
            )
        {
            return None;
        }
        Some(
            self.terminalize_session_failure(
                ports,
                session,
                TaskTransitionEvent::SessionError,
                SPEND_LIMIT_DECLINED,
                Some(DECLINED_WORKER.into()),
                RunFailure::from_error(task, snapshot.error.as_ref()),
            )
            .await,
        )
    }

    pub fn queue_spend_refused_send(&self, task: &ManagerTaskRecord, now: i64) -> bool {
        let state = parse_llm_runner_run_state(task);
        let Some(refusal) = state.worker_spend_refusal.as_ref().filter(|refusal| {
            refusal.run_id.as_deref().map_or_else(
                || {
                    state
                        .last_send
                        .as_ref()
                        .is_some_and(|send| send.send_id == refusal.send_id)
                },
                |run| state.status_run_id() == Some(run),
            )
        }) else {
            return false;
        };
        self.queue_spend_model_move(
            task,
            refusal.run_id.as_deref(),
            Some(&refusal.effect_id),
            refusal.restriction.clone(),
            now,
        )
    }

    pub(super) fn queue_spend_ended_run(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
        now: i64,
    ) -> bool {
        let state = parse_llm_runner_run_state(task);
        let Some(run) = snapshot
            .run_id
            .as_deref()
            .filter(|run| state.status_run_id() == Some(*run))
        else {
            return false;
        };
        let Some(run_state) = snapshot.state else {
            return false;
        };
        let evidence = SpendLimitEvidence::from_run_end(run_state, snapshot.error.as_ref());
        if !matches!(evidence, SpendLimitEvidence::Declined { .. })
            && self.queue_spend_refused_send(task, now)
        {
            return true;
        }
        let routing = crate::routing_cooldown::decode_routing_context(task.routing_json.as_deref());
        let restriction = worker_restriction(&routing)
            .filter(|restriction| restriction.cost_at(now.max(0) as u64).is_some());
        if restriction.is_none()
            && !state
                .run_sends
                .get(run)
                .is_some_and(worker_send_refuses_at_limit)
        {
            return false;
        }
        let restriction = match evidence {
            SpendLimitEvidence::MaySwitch(detail) => restriction
                .or_else(|| Some(SpendRestriction::new(&detail.limit, now.max(0) as u64))),
            SpendLimitEvidence::CannotSwitch(_) => None,
            SpendLimitEvidence::Declined { .. } | SpendLimitEvidence::NoLimit => return false,
        };
        self.queue_spend_model_move(task, Some(run), None, restriction, now)
    }

    fn queue_spend_model_move(
        &self,
        task: &ManagerTaskRecord,
        run: Option<&str>,
        send_effect: Option<&str>,
        restriction: Option<SpendRestriction>,
        now: i64,
    ) -> bool {
        if task.agent.as_deref() != Some("mason")
            || !matches!(task.task_state.as_deref(), Some("starting" | "running"))
        {
            return false;
        }
        let mut routing =
            crate::routing_cooldown::decode_routing_context(task.routing_json.as_deref());
        if !routing["modelPin"].is_null() {
            return false;
        }
        let Some(episode) = send_effect.or(run) else {
            return false;
        };
        let effect_id = format!("spend-model-move-{}-{episode}", task.background_task_id);
        if let Ok(Some(intent)) = self.ctx.store.get_intent(&effect_id) {
            if intent.terminal_reason.as_deref() != Some("worker_paused") {
                let payload: Value = serde_json::from_str(&intent.payload_json).unwrap_or_default();
                // There may still be a delayed terminal observation for this run after its
                // continuation has been queued. It must not be handled as a failure.
                return matches!(
                    intent.status,
                    EffectStatus::SentPending | EffectStatus::OutcomeUnknown
                ) || payload.get("continuation").is_some();
            }
        }
        let may_select = restriction
            .as_ref()
            .is_some_and(|restriction| restriction.switch_attempts == 0);
        if let Some(mut restriction) = restriction {
            if may_select {
                restriction.switch_attempts = 1;
            }
            if routing["spendFallbackModel"].is_null() {
                routing["spendFallbackModel"] = task
                    .model_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .unwrap_or(Value::Null);
                routing["spendFallbackRoute"] =
                    json!(route_identity_for_task(task).map(|route| route.route_key));
            }
            routing[WORKER_RESTRICTION] = json!(restriction);
            routing["spendMoveFrom"] = json!(task.background_task_id);
        }
        if let Some(object) = routing.as_object_mut() {
            object.remove("spendWaitingSend");
            object.remove("spendWaitingLaunch");
        }
        self.record_worker_model_move(
            task,
            effect_id,
            SPEND_LIMIT_MOVE,
            run,
            None,
            routing,
            json!({"skipSelection": !may_select, "refusedEffect": send_effect}),
            now,
        )
    }

    /// A model move needs both pieces of evidence: a terminal account limit and
    /// routing's refusal to admit another account for that model. Pool refusals
    /// alone also occur during short outages and must keep their existing wait.
    pub fn queue_quota_model_move(&self, task: &ManagerTaskRecord, now: i64) -> bool {
        let effect_id = format!("quota-model-move-{}", task.background_task_id);
        // A worker moves only once. A pause ends the move before that happens, so once the
        // pause is over, the same evidence may start it again.
        let ended_by_pause = |intent: &EffectIntent| {
            intent.status == EffectStatus::Superseded
                && intent.terminal_reason.as_deref() == Some("worker_paused")
        };
        if let Some(intent) = self
            .ctx
            .store
            .get_intent(&effect_id)
            .ok()
            .flatten()
            .filter(|intent| !ended_by_pause(intent))
        {
            let payload: Value = serde_json::from_str(&intent.payload_json).unwrap_or_default();
            return !matches!(
                intent.status,
                EffectStatus::Completed | EffectStatus::Terminal | EffectStatus::Superseded
            ) && (payload["waitForReset"] != true
                || intent.next_reconcile_at.is_some_and(|at| now >= at));
        }
        if task.agent.as_deref() != Some("mason") || task.task_state.as_deref() != Some("running") {
            return false;
        }
        let Some(quota) = broca_quota_record(task) else {
            return false;
        };
        if quota["routingWait"]["reason"] != "account_limit_exhausted"
            || quota["run"].as_str() != parse_llm_runner_run_state(task).status_run_id()
        {
            return false;
        }
        let pool = crate::llm_runner_consumer::refused_send::read_slot_prompt(task)
            .into_iter()
            .flat_map(|queue| queue.refused_sends)
            .find_map(|send| {
                crate::routing_wait::refusal_account_wait(
                    send.refusal["code"].as_str()?,
                    send.refusal.get("detail"),
                    now,
                    0,
                )
                .filter(|wait| wait.reason == "account_pool_exhausted")
                .map(|wait| (wait.reason, send.retry_at))
            })
            .or_else(|| {
                self.ctx
                    .store
                    .routing_wait_for_task(&task.background_task_id)
                    .ok()
                    .flatten()
                    .and_then(|raw| crate::routing_wait::RoutingWait::from_error_json(Some(&raw)))
                    .filter(|wait| wait.reason == "account_pool_exhausted")
                    .map(|wait| (wait.reason, wait.retry_at))
            });
        let Some((reason, retry_at)) = pool else {
            return false;
        };
        // An owner's pause is not permission to move the worker. Automatic
        // account pauses, including ones restored after restart, are eligible.
        if self.worker_is_paused(&task.background_task_id) {
            let progress: Value =
                serde_json::from_str(task.progress_json.as_deref().unwrap_or("{}"))
                    .unwrap_or_default();
            if progress["masonAccountPauseAt"].is_null() {
                return false;
            }
        }
        let Some(routing) = task
            .routing_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        else {
            return false;
        };
        self.record_worker_model_move(
            task,
            effect_id,
            &reason,
            quota["run"].as_str(),
            Some(retry_at),
            routing,
            json!({}),
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_worker_model_move(
        &self,
        task: &ManagerTaskRecord,
        effect_id: String,
        reason: &str,
        run: Option<&str>,
        retry_at: Option<i64>,
        routing: Value,
        mut payload: Value,
        now: i64,
    ) -> bool {
        let Some(item) = self
            .ctx
            .store
            .work_item_for_execution(&task.background_task_id)
            .ok()
            .flatten()
        else {
            return false;
        };
        let generation = self
            .ctx
            .store
            .executions(&item)
            .map(|ids| ids.len() + 1)
            .unwrap_or(1);
        let prompt = task.prompt.clone().unwrap_or_default();
        let launch = json!({
            "backgroundTaskId": deterministic_work_execution_task_id(&item, generation as i64),
            "workExecutionGeneration": generation, "workItemId": item,
            "launchIdempotencyKey": effect_id, "continueFrom": task.background_task_id,
            "parentSessionId": task.parent_session_id, "providerId": task.parent_provider_id,
            "directory": task.parent_directory, "targetRoot": parse_worktree(task).map(|wt| wt.repo_root),
            "agent":"mason", "workload":"mason", "description": task.description,
            "prompt": prompt, "initialPrompt":{"agent":"mason","parts":[{"type":"text","text":prompt}]},
            "routing": routing, "_quotaMoveRetryAt":retry_at,
        });
        payload["taskId"] = json!(task.background_task_id);
        payload["run"] = json!(run);
        payload["itemId"] = json!(item);
        payload["sourceRoute"] = json!(route_identity_for_task(task).map(|route| route.route_key));
        payload["launch"] = launch;
        payload["reason"] = json!(reason);
        payload["retryAt"] = json!(retry_at);
        // This coordinator outlives the old execution's terminal cleanup. Its
        // launch and re-arm receipts, not its reconcile attempt count, own dedup.
        let input = RecordIntentInput {
            effect_id,
            task_id: None,
            effect_type: "quota_model_move".into(),
            target_session: None,
            owner_provider: task.owner_provider_id.clone().unwrap_or_default(),
            intent_epoch: 0,
            transport: None,
            payload_json: payload.to_string(),
            reconcile_deadline: None,
        };
        let queued = self
            .ctx
            .store
            .record_routing_retry_effect(&input, reason, "{}", now, now)
            .is_ok();
        if queued && reason == SPEND_LIMIT_MOVE {
            self.remember_pending_spend_restriction(task, &payload["launch"]["routing"], now);
        }
        queued
    }

    pub async fn drive_quota_model_move(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        intent: &EffectIntent,
        now: i64,
    ) {
        let Some(current) = self.ctx.store.get_intent(&intent.effect_id).ok().flatten() else {
            return;
        };
        if !matches!(
            current.status,
            EffectStatus::SentPending | EffectStatus::OutcomeUnknown
        ) {
            return;
        }
        let intent = &current;
        let Ok(mut payload) = serde_json::from_str::<Value>(&intent.payload_json) else {
            return;
        };
        let mut saved_payload = intent.payload_json.clone();
        let prior_capacity_wait = serde_json::from_value::<crate::routing_wait::RoutingWait>(
            payload["capacityWait"].clone(),
        )
        .ok();
        if prior_capacity_wait
            .as_ref()
            .is_some_and(|wait| now < wait.retry_at)
        {
            return;
        }
        let Some(id) = payload["taskId"].as_str().map(str::to_owned) else {
            return;
        };
        let Some(task) = self.ctx.store.get_task(&id).ok().flatten() else {
            return;
        };
        if task.terminal_reason.as_deref()
            == Some(prefrontal_core::manager::SPEND_CONTINUATION_MODEL_UNAVAILABLE)
            && payload["reason"] == SPEND_LIMIT_MOVE
        {
            let _ = self
                .ctx
                .store
                .finish_unavailable_spend_move(&intent.effect_id, now);
            return;
        }
        let Some(item) = payload["itemId"].as_str().map(str::to_owned) else {
            return;
        };
        let Some(work_item) = self.ctx.store.get_item(&item).ok().flatten() else {
            return;
        };
        if work_item.status.as_str() == "cancelled" {
            let _ = self
                .ctx
                .store
                .refuse_cancelled_quota_move(&intent.effect_id);
            return;
        }
        if work_item.status.as_str() == "done" {
            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
            return;
        }
        let spend_move = payload["reason"] == SPEND_LIMIT_MOVE;
        let moved = task.terminal_reason.as_deref() == Some("quota_model_move");
        let waiting = payload["continuation"].is_string();
        let run_state = parse_llm_runner_run_state(&task);
        let still_source_run = if !spend_move || payload["run"].is_string() {
            run_state.status_run_id() == payload["run"].as_str()
        } else {
            run_state
                .worker_spend_refusal
                .as_ref()
                .is_some_and(|refusal| {
                    Some(refusal.effect_id.as_str()) == payload["refusedEffect"].as_str()
                        && run_state
                            .last_send
                            .as_ref()
                            .is_some_and(|send| send.send_id == refusal.send_id)
                })
        };
        if !moved
            && ((!spend_move && task.task_state.as_deref() != Some("running"))
                || (spend_move
                    && !matches!(task.task_state.as_deref(), Some("starting" | "running")))
                || (!waiting && !still_source_run)
                || route_identity_for_task(&task)
                    .map(|route| route.route_key)
                    .as_deref()
                    != payload["sourceRoute"].as_str())
        {
            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
            return;
        }
        // Someone can pause the worker while routing answers. Remember which hold is open now:
        // it is the only one that this move may end later.
        let hold = match self.ctx.store.task_hold(&id) {
            Ok(Some(TaskHold::Automatic { paused_at })) => Some(paused_at),
            Ok(None) => None,
            Ok(Some(TaskHold::Explicit)) if payload["selected"] == true && !spend_move => None,
            Ok(Some(TaskHold::Explicit)) | Err(_) => return,
        };
        if spend_move && waiting {
            if !Box::pin(self.ensure_spend_continuation(
                ports.as_ref(),
                &task,
                intent,
                &payload,
                hold,
                now,
            ))
            .await
            {
                return;
            }
            match payload["retryAt"].as_i64() {
                Some(at) if now < at => {
                    let _ = self.ctx.store.reschedule_reconcile(&intent.effect_id, at);
                    return;
                }
                None => {
                    let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
                    return;
                }
                Some(_) => {}
            }
        }
        if let Some(pin) = payload["launch"]["routing"]["modelPin"].as_str() {
            let text = format!("{pin} is out of quota on every account, and this worker is pinned to it, so core didn't move it to another model. It waits for the quota to reset. To move it now, run it again without the pin.");
            if self
                .ctx
                .store
                .complete_quota_model_move(&intent.effect_id, &id, &id, &text, false, now)
                .is_ok()
            {
                Box::pin(self.reconcile_mason_account_pause(ports.as_ref(), &task, now)).await;
            }
            return;
        }
        if payload["selected"] != true {
            let Some(mut input) = routing_select_input(
                &payload["launch"]["routing"],
                Some(id.clone()),
                Some(item.clone()),
                task.parent_session_id.clone(),
                task_route_completion(&task),
            ) else {
                return;
            };
            // Keep the original demand and exclusions. Routing, not core, decides
            // when the exhausted model may be chosen again after its reset.
            if let Some(substrate) = worker_substrate(&task) {
                input.run_on(substrate);
            }
            if spend_move {
                input.cost = Some(cortexkit_role_routing::cost::Cost::NothingExtra);
            }
            let selected = if spend_move && payload["skipSelection"] == true {
                Err("spend move already attempted".into())
            } else {
                crate::routing_cooldown::task_recorder(&self.ctx.route_cooldown_recorder, &task)
                    .select_route(input)
                    .await
            };
            match selected {
                Ok(selected)
                    if spend_move
                        || Some(selected.selected.route_key.as_str())
                            != route_identity_for_task(&task)
                                .as_ref()
                                .map(|route| route.route_key.as_str()) =>
                {
                    payload["selected"] = json!(true);
                    payload["waitForReset"] = json!(false);
                    payload
                        .as_object_mut()
                        .expect("quota move payload object")
                        .remove("capacityWait");
                    payload["candidate"] = json!(selected.selected.route_key);
                    // The spending successor selects on its own scope. A
                    // preflight must not lend it the old worker's decision.
                    if let Some(routing) = payload["launch"]["routing"].as_object_mut() {
                        for key in [
                            "decisionID",
                            "decisionId",
                            "decisionSurface",
                            "selectionDecisionID",
                            "selectionDecisionSurface",
                            "routeKey",
                        ] {
                            routing.remove(key);
                        }
                    }
                }
                Err(error) if spend_move => {
                    let retry_at = crate::routing_cooldown::v1_select_refusal(&error)
                        .and_then(|refusal| refusal.wait_until_ms())
                        .and_then(|at| i64::try_from(at).ok())
                        .filter(|at| *at > now);
                    payload["retryAt"] = json!(retry_at);
                    payload["waitForReset"] = json!(retry_at.is_some());
                    payload["selectionRefusal"] = json!(error);
                    payload["continuation"] = json!(format!("{}-continue", intent.effect_id));
                    if let Some(restriction) =
                        payload["launch"]["routing"][WORKER_RESTRICTION].as_object_mut()
                    {
                        restriction.insert("next_try_at_ms".into(), json!(retry_at));
                    }
                    if self
                        .ctx
                        .store
                        .update_quota_move_payload(
                            &intent.effect_id,
                            &saved_payload,
                            &payload.to_string(),
                        )
                        .unwrap_or(false)
                        && Box::pin(self.ensure_spend_continuation(
                            ports.as_ref(),
                            &task,
                            intent,
                            &payload,
                            hold,
                            now,
                        ))
                        .await
                    {
                        if let Some(at) = retry_at {
                            let _ = self.ctx.store.reschedule_reconcile(&intent.effect_id, at);
                        } else {
                            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
                        }
                    }
                    return;
                }
                outcome => {
                    payload["waitForReset"] = json!(true);
                    let evidence = match outcome {
                        Err(error) => error,
                        Ok(_) => "account_pool_exhausted".into(),
                    };
                    let probes = prior_capacity_wait
                        .as_ref()
                        .map_or(0, |wait| wait.refused_probes);
                    let capacity = crate::routing_wait::RoutingWait::select_after(
                        &evidence,
                        now,
                        i64::MAX,
                        probes,
                    )
                    .filter(|wait| wait.reason == crate::routing_wait::CONCURRENCY_FULL);
                    payload["capacityWait"] = json!(capacity);
                    payload["selectionRefusal"] = json!(evidence);
                    if !self
                        .ctx
                        .store
                        .update_quota_move_payload(
                            &intent.effect_id,
                            &intent.payload_json,
                            &payload.to_string(),
                        )
                        .unwrap_or(false)
                    {
                        return;
                    }
                    let retry = capacity.map_or_else(
                        || {
                            payload["retryAt"]
                                .as_i64()
                                .unwrap_or(now + 120_000)
                                .max(now + 1_000)
                        },
                        |wait| wait.retry_at,
                    );
                    let _ = self
                        .ctx
                        .store
                        .reschedule_reconcile(&intent.effect_id, retry);
                    Box::pin(self.reconcile_mason_account_pause(ports.as_ref(), &task, now)).await;
                    return;
                }
            }
            let selected = payload.to_string();
            if !self
                .ctx
                .store
                .update_quota_move_payload(&intent.effect_id, &saved_payload, &selected)
                .unwrap_or(false)
            {
                return;
            }
            saved_payload = selected;
        }
        if !moved {
            if spend_move
                && waiting
                && !Box::pin(self.stop_waiting_spend_run(
                    &task,
                    intent,
                    &mut payload,
                    &mut saved_payload,
                    now,
                ))
                .await
            {
                return;
            }
            if !self
                .ctx
                .store
                .end_account_hold_for_model_move(&intent.effect_id, &id, hold, now)
                .unwrap_or(false)
            {
                return;
            }
            if spend_move {
                if let Some(refused) = payload["refusedEffect"].as_str() {
                    let _ = self.ctx.store.supersede_intent(refused, now);
                }
            }
            // The coordinator is already durable, so a crash after this terminal
            // transition still finds the exact continue-from source and receipts.
            let run_failure = broca_quota_record(&task).and_then(|quota| {
                let state = parse_llm_runner_run_state(&task);
                let run = quota["run"].as_str()?;
                if state.status_run_id() != Some(run) {
                    return None;
                }
                let causes = RunnerCauses::from_value(&quota["runnerCauses"])?;
                Some(Box::new(RunFailure::new(&task, causes)))
            });
            if !self
                .finalize_runner_failure(
                    ports.as_ref(),
                    &task,
                    TaskTransitionEvent::SessionError,
                    "quota_model_move",
                    None,
                    true,
                    run_failure.as_deref(),
                )
                .await
                .unwrap_or(false)
            {
                return;
            }
        }
        if payload["messagesFrozen"] != true {
            // The successor starts a new conversation. The old worker has ended, so nothing
            // more can be sent to it, and its messages and answers are complete. Saving them
            // with the launch gives every replay the same first message. The brief of a
            // worker that was itself a retry already repeats what came before it.
            let Ok(messages) = earlier_messages(&self.ctx.store, std::slice::from_ref(&id)) else {
                return;
            };
            if let Some(messages) = messages {
                let brief = payload["launch"]["prompt"].as_str().unwrap_or_default();
                let prompt = format!("{brief}\n\n{messages}");
                payload["launch"]["initialPrompt"] =
                    json!({"agent":"mason","parts":[{"type":"text","text":prompt}]});
                payload["launch"]["prompt"] = json!(prompt);
            }
            payload["messagesFrozen"] = json!(true);
            if !self
                .ctx
                .store
                .update_quota_move_payload(&intent.effect_id, &saved_payload, &payload.to_string())
                .unwrap_or(false)
            {
                return;
            }
        }
        if self
            .ctx
            .store
            .work_item_campaign(&item)
            .ok()
            .flatten()
            .is_some()
        {
            let result = self.ctx.store.rearm_slice_continuing(
                &prefrontal_core::work_graph::types::RearmSliceInput {
                    item_id: item.clone(),
                    idempotency_key: intent.effect_id.clone(),
                    caller_session_id: task.parent_session_id.clone(),
                },
                &prefrontal_core::work_graph::types::RearmContinuation {
                    continue_from: Some(id.clone()),
                    addendum: None,
                },
            );
            if result.is_err() {
                return;
            }
        } else {
            if self
                .ctx
                .store
                .operator_launch_receipt(
                    task.parent_session_id.as_deref().unwrap_or_default(),
                    &intent.effect_id,
                )
                .ok()
                .flatten()
                .is_none()
            {
                if self
                    .ctx
                    .store
                    .executions(&item)
                    .ok()
                    .and_then(|ids| ids.last().cloned())
                    .as_deref()
                    != Some(&id)
                {
                    let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
                    return;
                }
                if Box::pin(self.task_lifecycle_launch(ports.clone(), payload["launch"].clone()))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
        let Some(successor) = self
            .ctx
            .store
            .executions(&item)
            .ok()
            .and_then(|ids| ids.last().cloned())
            .filter(|last| last != &id)
            .and_then(|id| self.ctx.store.get_task(&id).ok().flatten())
        else {
            return;
        };
        let Some(new) = route_identity_for_task(&successor).map(|route| route.route_key) else {
            return;
        };
        let old = route_identity_for_task(&task)
            .map(|route| route.route_key)
            .unwrap_or_default();
        let text = if spend_move {
            if new == old {
                format!("A spending limit is reached, and no model without extra cost can take this work. It waits on {old}, with its saved work. The person has a card about the limit; the work goes on when they allow more, or when the limit starts anew.")
            } else {
                format!("A spending limit is reached for {old}. This work goes on with {new}, which costs nothing extra, at the same demand. The new worker continues from the saved work.")
            }
        } else {
            format!("{old} ran out of quota on every account, so core moved this work to {new} at the same demand. The new worker continues from the saved work.")
        };
        let _ = self.ctx.store.complete_quota_model_move(
            &intent.effect_id,
            &id,
            &successor.background_task_id,
            &text,
            new != old,
            now,
        );
    }

    /// A Broca worker's run ended on an exhausted provider quota or account limit. Returns
    /// true when this call owned the outcome.
    ///
    /// Named account limits use fresh same-model admissions without spending the
    /// resume allowance; a repeated limit on that account waits for routing's horizon.
    /// Provider-wide quota can switch a launch before tool work. After work started,
    /// that provider-wide wall fails resumably with the retained conversation and
    /// worktree, its reset recorded for a later `work prompt`.
    pub async fn handle_broca_quota_exhaustion(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        quota: &crate::llm_runner_consumer::BrocaQuotaExhaustion,
        now: i64,
    ) -> bool {
        self.handle_run_quota_exhaustion(ports, task, session_id, quota, None, now)
            .await
    }

    pub(super) async fn handle_run_quota_exhaustion(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        quota: &crate::llm_runner_consumer::BrocaQuotaExhaustion,
        run_failure: Option<Box<RunFailure>>,
        now: i64,
    ) -> bool {
        // Box the recovery future: nested stream and status recovery polls must not
        // overflow the executor thread's stack.
        Box::pin(async move {
            self.handle_broca_quota_exhaustion_inner(
                ports,
                task,
                session_id,
                quota,
                run_failure,
                now,
            )
            .await
        })
        .await
    }

    async fn handle_broca_quota_exhaustion_inner(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        quota: &crate::llm_runner_consumer::BrocaQuotaExhaustion,
        run_failure: Option<Box<RunFailure>>,
        now: i64,
    ) -> bool {
        if task.task_state.as_deref() != Some("running") {
            return false;
        }
        let current = match self.ctx.store.get_task(&task.background_task_id) {
            Ok(Some(current)) => current,
            _ => return false,
        };
        if current.task_state.as_deref() != Some("running") {
            return true;
        }
        // A status reply can race the next episode's admission. Never apply
        // the old run's quota error to the worker's newer recorded send.
        if parse_llm_runner_run_state(&current).status_run_id()
            != parse_llm_runner_run_state(task).status_run_id()
        {
            return true;
        }
        let task = &current;
        let run = parse_llm_runner_run_state(task)
            .status_run_id()
            .map(str::to_string);
        if run
            .as_deref()
            .is_some_and(|run| route_switch_left_run(task, run))
        {
            // A switch already abandoned this run; the next route's send is on its way and
            // Broca has not reported its run yet.
            self.clear_pending_session_error(session_id);
            return true;
        }
        if self.pinned_revival_quota(task, now).is_some() {
            // The revival delivery check owns this refusal and its completion
            // notice. Do not start a competing admission for the refused prompt.
            self.clear_pending_session_error(session_id);
            return true;
        }
        // A billing wall that names its credential is one account out of credit, not the
        // provider: like a named account limit, it continues on the same model with a fresh
        // admission, and routing's account selection picks another of the provider's
        // credentials. Only an unnamed billing wall walls the provider (below).
        let named_billing_wall = quota.is_billing_wall() && quota.account_scoped;
        if quota.normalized_provider_code() == Some("account_limit_exhausted")
            || quota.class.as_deref() == Some("account_limit_exhausted")
            || named_billing_wall
        {
            // Recovery deduplication owns sends, not account evidence. A later status
            // can supply the reset that an earlier report lacked, or retry a failed report.
            if let Some(decision_id) = route_decision_id_for_task(task) {
                let error = Some(format!("account_limit_exhausted: {}", quota.describe()));
                let provider = task_model_provider(task).unwrap_or_default();
                let runner_reports = self.runner_reports_admissions_for_task(task);
                let evidence = if runner_reports {
                    None
                } else {
                    quota
                        .provider_outcome()
                        .or_else(|| quota.credential_refusal_outcome(&provider))
                };
                let local_run = run.as_deref().unwrap_or(task.background_task_id.as_str());
                let modern = match crate::routing_report::enqueue_outcome(
                    &self.ctx.store,
                    &decision_id,
                    local_run,
                    &task.background_task_id,
                    RouteOutcome::Interrupted,
                    evidence.as_ref(),
                    None,
                    now,
                    run.is_some(),
                ) {
                    Ok(modern) => modern,
                    Err(error) => {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist account-limit route.report: {error}");
                        return true;
                    }
                };
                let recorder =
                    crate::routing_cooldown::task_recorder(&self.ctx.route_cooldown_recorder, task);
                let reported = if (modern || runner_reports) && evidence.is_none() {
                    Ok(())
                } else if let Some(provider) = evidence {
                    recorder
                        .set_decision_outcome_with_provider(
                            &decision_id,
                            RouteOutcome::Interrupted,
                            error,
                            provider,
                        )
                        .await
                } else {
                    recorder
                        .set_decision_outcome(&decision_id, RouteOutcome::Interrupted, error)
                        .await
                };
                if let Err(error) = reported {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] account exhaustion report for {decision_id} failed: {error}");
                    return true;
                }
            }
            let exhausted = if named_billing_wall {
                "ran out of credit"
            } else {
                "exhausted its quota"
            };
            let continuation_id = run
                .as_deref()
                .map(|run| format!("account-reprobe-{}-{run}", task.background_task_id));
            // The failed run can be reported again before the successor's run
            // ID arrives. Its durable send owns retries, including after restart.
            if quota
                .account_ref
                .as_deref()
                .is_some_and(|account| !account.trim().is_empty())
                && continuation_id
                    .as_deref()
                    .is_some_and(|id| self.ctx.store.get_intent(id).ok().flatten().is_some())
            {
                return true;
            }
            if self
                .routing_wait_for_task(&task.background_task_id)
                .is_some()
            {
                return true;
            }
            let named_account = quota
                .account_ref
                .as_deref()
                .filter(|account| !account.trim().is_empty());
            let run_state = parse_llm_runner_run_state(task);
            let refused_revival =
                if let Some(send) = run.as_deref().and_then(|run| run_state.run_sends.get(run)) {
                    match self.ctx.store.revival_prompt_intent(
                        &task.background_task_id,
                        task.started_at.unwrap_or(task.time_created),
                    ) {
                        Ok(Some(prompt))
                            if prompt.effect_id == send.send_id
                                && prompt.target_session.as_deref() == Some(session_id) =>
                        {
                            match prompt.status {
                                // Broca can publish the failed run just before dispatch settles the intent.
                                EffectStatus::SentPending | EffectStatus::OutcomeUnknown => {
                                    return true
                                }
                                _ => is_revival_account_refusal(&prompt).then_some(prompt),
                            }
                        }
                        Ok(_) => None,
                        Err(_) => return true,
                    }
                } else {
                    None
                };
            let mut resume = broca_interrupt_resume_state(task.progress_json.as_deref());
            resume.prune_outages(now);
            let charged = run
                .as_deref()
                .is_some_and(|run| resume.resumed_run_ids.iter().any(|id| id == run));
            let previous_record = task
                .progress_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .and_then(|progress| {
                    progress
                        .get(BROCA_QUOTA_EXHAUSTED_KEY)
                        .or_else(|| progress.get("brocaAccountQuotaHistory"))
                        .cloned()
                });
            let previous = previous_record
                .as_ref()
                .and_then(|value| value.get("routingWait").cloned())
                .and_then(|value| {
                    serde_json::from_value::<crate::routing_wait::RoutingWait>(value).ok()
                });
            let same_run = previous_record
                .as_ref()
                .is_some_and(|value| value["run"].as_str() == run.as_deref());
            let same_account_repeat = named_account.is_some_and(|account| {
                previous_record.as_ref().is_some_and(|value| {
                    value["accountRef"].as_str() == Some(account)
                        && (!same_run || value["sameAccountRepeat"] == true)
                })
            });
            let deadline = i64::MAX;
            let failures = if previous.is_some() && named_account.is_none() {
                1
            } else {
                0
            };
            let detail = json!({"provider_code":"account_limit_exhausted", "account_ref":quota.account_ref,"resets_at_ms":quota.resets_at_ms,
                "retry_after_secs":quota.retry_after_ms.map(|delay| delay as f64 / 1_000.0)});
            let provider = task_model_provider(task).unwrap_or_default();
            let recorder =
                crate::routing_cooldown::task_recorder(&self.ctx.route_cooldown_recorder, task);
            let mut wait = if let Some(wait) = previous.as_ref().filter(|_| same_run) {
                // Recovery may find the reservation before its intent was born.
                // Preserve its clock rather than turning a delayed retry immediate.
                wait.clone()
            } else if same_account_repeat {
                // A new admission landed on the same exhausted account. Stop
                // cycling through runs and use routing's current account horizon.
                let reading = recorder
                    .account_reset(&provider, named_account.unwrap())
                    .await
                    .ok()
                    .flatten()
                    .filter(|at| *at > now);
                // The first immediate sibling attempt was not a quota re-probe.
                // Start the existing backoff only when this repeated account waits.
                let repeat_failures = i64::from(
                    previous_record
                        .as_ref()
                        .is_some_and(|value| value["sameAccountRepeat"] == true),
                );
                let mut wait = crate::routing_wait::mason_account_wait(
                    "account_limit_exhausted",
                    Some(&detail),
                    now,
                    repeat_failures,
                )
                .expect("typed account limit");
                if quota.retry_after_ms.is_none() {
                    if let Some(at) = reading {
                        wait.retry_at = at;
                        wait.reading_resets_at_ms = Some(at);
                    }
                }
                wait
            } else {
                crate::routing_wait::terminal_account_wait_with_routing(
                    Some(recorder.as_ref()),
                    &provider,
                    &detail,
                    now,
                    deadline,
                    failures,
                )
                .await
            };
            wait.deadline = deadline;
            let mut record = json!({"run":run,"accountRef":quota.account_ref,"credentialId":quota.provider_outcome().and_then(|provider| provider.credential_id).or_else(|| quota.credential_id.clone()),"resetsAtMs":quota.resets_at_ms,"accountScoped":quota.account_scoped,"sameAccountRepeat":same_account_repeat,"routingWait":wait});
            // The account hold can end in a model move after a restart. Keep the
            // failed run's causes with the hold until it is settled or replaced.
            if let Some(failure) = run_failure.as_ref() {
                record["runnerCauses"] = failure.causes.to_value();
            } else if let Some(causes) = previous_record
                .as_ref()
                .filter(|_| same_run)
                .and_then(|record| RunnerCauses::from_value(&record["runnerCauses"]))
            {
                record["runnerCauses"] = causes.to_value();
            }
            self.persist_progress_key(
                &task.background_task_id,
                BROCA_QUOTA_EXHAUSTED_KEY,
                Some(record),
                now,
            );
            if now >= deadline || wait.retry_at > deadline {
                let error: Value =
                    serde_json::from_str(&wait.expired_json()).expect("routing error JSON");
                self.terminalize_session_failure(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionError,
                    crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED,
                    error["message"].as_str().map(str::to_owned),
                    run_failure,
                )
                .await;
                return true;
            }
            let mut payload = if let Some(prompt) = &refused_revival {
                // Failed admission never put these instructions in the session. Give them a
                // new admission identity, but keep the owner's original instruction and policy.
                let Ok(mut payload) = serde_json::from_str::<Value>(&prompt.payload_json) else {
                    return true;
                };
                payload["broca_account_retry_prompt"] = json!(prompt.effect_id);
                payload
            } else {
                // A normal quota continuation must not replay text already delivered to the session.
                let text = format!("The runner ended run {} because its account {exhausted}. Continue the work already in this session on the same model. Inspect the current files and completed tool results before acting; do not repeat completed edits, commands, or answered questions. The previous run is terminal; this is a new admission, not a replay.", run.as_deref().unwrap_or("(unrecorded)"));
                match worker_nudge_payload(task, session_id, &text) {
                    Ok(payload) => payload,
                    Err(error) => {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] {error}");
                        return true;
                    }
                }
            };
            payload["routingWaitBudget"] = json!(wait);
            payload["broca_account_retry_run"] = json!(run);
            if let Err(error) = ports.apply_worker_prompt_context("prompt_session", &mut payload) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: account continuation context for {} failed: {error}", task.background_task_id);
                return true;
            }
            if named_account.is_some() {
                let Some(effect_id) = continuation_id else {
                    self.terminalize_session_failure(
                        ports,
                        session_id,
                        TaskTransitionEvent::SessionError,
                        crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED,
                        Some(
                            "account_limit_exhausted: no failed run identity for a fresh admission"
                                .into(),
                        ),
                        run_failure,
                    )
                    .await;
                    return true;
                };
                let input = RecordIntentInput {
                    effect_id: effect_id.clone(),
                    task_id: Some(task.background_task_id.clone()),
                    effect_type: "prompt_session".into(),
                    target_session: Some(session_id.into()),
                    owner_provider: task
                        .owner_provider_id
                        .clone()
                        .unwrap_or_else(|| BROCA_SUBSTRATE_OWNER.into()),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: payload.to_string(),
                    reconcile_deadline: Some(deadline),
                };
                if !charged {
                    // Remember the failed run before I/O. A crash or an
                    // admission retry must find the same continuation, without
                    // charging the worker-failure count or hourly outage allowance.
                    resume.record_resume(
                        run.as_deref().unwrap().to_string(),
                        BrocaResumeCause {
                            kind: "account_limit_exhausted".into(),
                            provider: Some(provider.clone()),
                            evidence: quota.describe(),
                            interruption_reason: Some("account_limit_exhausted".into()),
                            provider_health: None,
                        },
                        now,
                    );
                    if !self.persist_progress_key(
                        &task.background_task_id,
                        BROCA_INTERRUPT_RESUME_KEY,
                        Some(resume.to_value()),
                        now,
                    ) {
                        return true;
                    }
                }
                // Birth and the active-task fence are atomic: a cancellation
                // that won during the status read must not launch a successor.
                if self
                    .ctx
                    .store
                    .record_routing_retry_effect(
                        &input,
                        &wait.reason,
                        &wait.error_json(),
                        wait.next_recheck_at(now),
                        now,
                    )
                    .is_err()
                {
                    return true;
                }
                let Some(intent) = self.ctx.store.get_intent(&effect_id).ok().flatten() else {
                    return true;
                };
                if !wait.recheck_due(intent.next_reconcile_at, now) {
                    self.clear_pending_session_error(session_id);
                    return true;
                }
                #[cfg(any(test, feature = "test-support"))]
                {
                    let outcome = self
                        .dispatch_outcome_override
                        .lock()
                        .expect("dispatch outcome override poisoned")
                        .clone();
                    if let Some(outcome) = outcome {
                        self.scripted_dispatch_calls
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if let prefrontal_core::effects::ReconcileProbe::Resolved(outcome) =
                            crate::redrive_probe::map_redrive_outcome(outcome)
                        {
                            let _ = self
                                .ctx
                                .store
                                .resolve_reconciled_intent(&effect_id, &outcome, now);
                        }
                        self.clear_pending_session_error(session_id);
                        return true;
                    }
                }
                Box::pin(ports.reconcile_substrate_intent(
                    &intent,
                    now,
                    &ReconcileBackoff::default(),
                ))
                .await;
                self.clear_pending_session_error(session_id);
                return true;
            }
            let Some(send_id) = refused_revival
                .as_ref()
                .map(|prompt| prompt.effect_id.as_str())
                .or_else(|| {
                    run_state
                        .last_send
                        .as_ref()
                        .map(|send| send.send_id.as_str())
                })
            else {
                self.terminalize_session_failure(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionError,
                    crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED,
                    Some(format!(
                        "account_limit_exhausted: no recorded send for a continuation; {}",
                        wait.message()
                    )),
                    run_failure,
                )
                .await;
                return true;
            };
            let prefix = format!("account-reprobe-{}-", task.background_task_id);
            // Reconciliation rechecks the same send. Only a probe that started
            // a new failed run needs a fresh identity. Derive its attempt from
            // the admitting send, even after its settled intent is pruned.
            let admitted_probe = run
                .as_deref()
                .and_then(|run| run_state.run_sends.get(run))
                .map(|send| send.send_id.as_str())
                .filter(|id| id.starts_with(&prefix));
            let effect_id = if let Some(probe_id) = admitted_probe {
                const ATTEMPT_SUFFIX: &str = "-reprobe-attempt-";
                // Older IDs may already have several copies of the prefix.
                let base = probe_id.trim_start_matches(&prefix);
                let (base, attempt) = base
                    .rsplit_once(ATTEMPT_SUFFIX)
                    .and_then(|(base, attempt)| attempt.parse::<u64>().ok().map(|n| (base, n)))
                    .unwrap_or((base, 0));
                format!(
                    "{prefix}{base}{ATTEMPT_SUFFIX}{}",
                    attempt.saturating_add(1)
                )
            } else if send_id.starts_with(&prefix) {
                return true;
            } else {
                format!("{prefix}{send_id}")
            };
            let input = RecordIntentInput {
                effect_id,
                task_id: Some(task.background_task_id.clone()),
                effect_type: "prompt_session".into(),
                target_session: Some(session_id.into()),
                owner_provider: task
                    .owner_provider_id
                    .clone()
                    .unwrap_or_else(|| BROCA_SUBSTRATE_OWNER.into()),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: payload.to_string(),
                reconcile_deadline: Some(deadline),
            };
            if let Err(error) = self.ctx.store.record_routing_retry_effect(
                &input,
                &wait.reason,
                &wait.error_json(),
                wait.next_recheck_at(now),
                now,
            ) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: account-limit retry was not recorded for {}: {error}", task.background_task_id);
            }
            return true;
        }
        // An out-of-credit error with no account named is a billing wall on the whole
        // provider: routing stops selecting the provider until the wall's horizon passes,
        // and this work item's retries exclude it. Both are recorded before any reroute,
        // so neither the switch below nor a later retry of the item selects it again.
        let refreshed;
        let task = if quota.is_provider_billing_wall() {
            self.record_broca_billing_wall(task, quota, run.as_deref(), now)
                .await;
            // Recording the wall writes the task's progress, and the reroute below stores
            // its next route with a compare-and-set on the row version: read it again.
            refreshed = match self.ctx.store.get_task(&task.background_task_id) {
                Ok(Some(refreshed)) if refreshed.task_state.as_deref() == Some("running") => {
                    refreshed
                }
                Ok(_) => return true,
                Err(_) => return false,
            };
            &refreshed
        } else {
            task
        };
        if self
            .reroute_quota_exhausted_launch(ports, task, session_id, quota, run.as_deref(), now)
            .await
        {
            return true;
        }
        if quota.account_scoped && !quota.is_billing_wall() {
            if let Some(stop) = quota
                .account_ref
                .as_deref()
                .and_then(|account| PinnedQuotaStop::for_run(task, account))
            {
                let _ = self
                    .finish_pinned_quota_stop(ports, task, stop, run_failure, now)
                    .await;
                return true;
            }
        }
        let route = route_identity_for_task(task).map(|identity| identity.route_key);
        let run_label = run.unwrap_or_else(|| "(run id not recorded)".to_string());
        let resets_at = quota.resets_at_ms.and_then(|at| {
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(at)
                .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        });
        let billing_provider = quota
            .is_provider_billing_wall()
            .then(|| task_model_provider(task))
            .flatten();
        let record = json!({
            "run": run_label,
            "routeKey": route,
            "resetsAtMs": quota.resets_at_ms,
            "resetsAt": resets_at,
            // A billing wall has no reset; routing hears the bounded re-probe horizon.
            "retryAfterSecs": if quota.is_provider_billing_wall() { Some(BILLING_WALL_REPROBE_SECS) } else { quota.retry_after_secs(now) },
            "accountScoped": quota.account_scoped,
            "accountRef": quota.account_ref,
            "billingWall": quota.is_provider_billing_wall(),
            "provider": billing_provider,
            "observedAt": now,
        });
        if quota.account_scoped {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] INFO: worker task {} run {run_label} hit an exhausted provider account ({}); task failed resumably, no route wall recorded",
                task.background_task_id,
                quota.describe()
            );
        }
        self.persist_progress_key(
            &task.background_task_id,
            BROCA_QUOTA_EXHAUSTED_KEY,
            Some(record),
            now,
        );
        self.terminalize_session_failure(
            ports,
            session_id,
            TaskTransitionEvent::SessionError,
            crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED,
            Some(if quota.is_provider_billing_wall() {
                broca_billing_wall_last_error(
                    &run_label,
                    route.as_deref(),
                    billing_provider.as_deref(),
                    quota,
                )
            } else {
                broca_quota_last_error(&run_label, route.as_deref(), quota, now)
            }),
            run_failure,
        )
        .await;
        true
    }

    /// Tell routing that the task's provider is out of credit, and exclude that provider
    /// from the task's work item retries. Only for a billing wall that names no credential:
    /// a named credential is one account out of credit, which the account rotation above
    /// handles without walling the provider. Routing stores the wall as wall_class billing
    /// on the provider (`route.record_cooldown` with `providerWide`), which break-glass
    /// never relaxes; it holds for the bounded re-probe horizon because no quota poll
    /// reads a credit balance. The item exclusion is the same table a provider's content
    /// policy refusal writes, so a retry of the item avoids the provider and `work show`
    /// lists it. Both writes are soft: a failure is logged and the reroute still runs.
    pub async fn record_broca_billing_wall(
        &self,
        task: &ManagerTaskRecord,
        quota: &crate::llm_runner_consumer::BrocaQuotaExhaustion,
        run: Option<&str>,
        now: i64,
    ) {
        // A run is observed more than once (status poll and stream error). Count its wall
        // in routing once.
        let progress = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let already = run.is_some_and(|run| {
            progress
                .as_ref()
                .and_then(|value| value[BROCA_BILLING_WALL_KEY]["run"].as_str())
                == Some(run)
        });
        if already {
            return;
        }
        let provider = task_model_provider(task).filter(|provider| !provider.is_empty());
        match route_identity_for_task(task) {
            Some(route) => {
                let Some(update) = crate::llm_runner_consumer::provider_billing_wall_update(quota, provider.as_deref().unwrap_or("the provider"), route.route_key, route.capacity_key, now) else { return; };
                if let Err(error) = crate::routing_cooldown::task_recorder(&self.ctx.route_cooldown_recorder, task).record_cooldown(update).await {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: billing wall for task {} was not recorded with routing: {error}", task.background_task_id);
                }
            }
            None => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: billing wall for task {} had no route metadata; no routing wall recorded", task.background_task_id),
        }
        if let Some(provider) = provider {
            let exclusion = prefrontal_core::manager::provider_policy::ProviderPolicyRefusal {
                provider,
                provider_code: BILLING_WALL_EXCLUSION_CODE.to_string(),
                refused_at: now,
            };
            match self.ctx.store.work_item_for_execution(&task.background_task_id) {
                Ok(Some(item)) => {
                    if let Err(error) = self.ctx.store.record_work_policy_refusal(&item, &exclusion) {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: billing wall exclusion for item {item} was not recorded: {error}");
                    }
                }
                Ok(None) => {}
                Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: billing wall exclusion for task {} could not read its work item: {error}", task.background_task_id),
            }
        }
        if let Some(run) = run {
            self.persist_progress_key(
                &task.background_task_id,
                BROCA_BILLING_WALL_KEY,
                Some(json!({"run": run, "observedAt": now})),
                now,
            );
        }
    }

    /// Switch a Broca worker whose provider quota ran out before any tool call ran to the
    /// next route. Returns true when the task stays running: the next route was prompted,
    /// or a prompt is already in flight and this observation should wait for it.
    pub async fn reroute_quota_exhausted_launch(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        quota: &crate::llm_runner_consumer::BrocaQuotaExhaustion,
        run: Option<&str>,
        now: i64,
    ) -> bool {
        if model_resolution_reselect_attempts(task) >= MODEL_RESOLUTION_RESELECT_MAX {
            return false;
        }
        // An unreadable transcript cannot prove no tool call ran; switching the model under
        // work that may have happened is worse than a resumable failure.
        let Some(messages) = Box::pin(self.liveness_transcript_as(task, "quota_reroute")).await
        else {
            return false;
        };
        if worker_executed_tool_call(&messages) {
            return false;
        }
        if self.prompt_intent_pending_or_unreadable(session_id) {
            return true;
        }
        let reset = quota.reset_phrase(now);
        let detail = quota.describe();
        let billing_provider = quota
            .is_provider_billing_wall()
            .then(|| task_model_provider(task))
            .flatten()
            .filter(|provider| !provider.is_empty());
        // One exhausted account Broca names is not a wall on the model route: routing hears
        // `interrupted`, the outcome its failure streak ignores, with no quota horizon.
        let route_outcome = if quota.is_provider_billing_wall() {
            // The billing wall itself went to routing as a provider cooldown; the decision
            // carries the same bounded horizon rather than a reset that will never come.
            RouteOutcome::QuotaExhausted {
                retry_after_secs: BILLING_WALL_REPROBE_SECS,
            }
        } else if quota.account_scoped {
            RouteOutcome::Interrupted
        } else {
            quota
                .retry_after_secs(now)
                .map(|retry_after_secs| RouteOutcome::QuotaExhausted { retry_after_secs })
                .unwrap_or(RouteOutcome::LaunchFailed)
        };
        let (routing_summary, continuation_prompt, switch_reason) = if quota
            .is_provider_billing_wall()
        {
            let provider = billing_provider.as_deref().unwrap_or("the provider");
            (
                format!("{provider} is out of credit (billing wall) before any tool call ran; {detail}"),
                BILLING_WALL_CONTINUATION_PROMPT.to_string(),
                format!("{provider} is out of credit (billing wall) before any tool call ran; it is excluded for this work"),
            )
        } else {
            (
                format!("provider quota exhausted before any tool call ran; it resets {reset}; {detail}"),
                QUOTA_EXHAUSTED_CONTINUATION_PROMPT.to_string(),
                format!("provider quota exhausted before any tool call ran (it resets {reset})"),
            )
        };
        let exclude_provider = billing_provider;
        let switched = self
            .switch_launch_route_and_prompt(
                ports,
                task,
                session_id,
                LaunchRouteRefusal {
                    route_outcome,
                    routing_summary,
                    continuation_prompt,
                    switch_reason,
                    failed_run: run.map(str::to_string),
                    prompt_id_prefix: "quota-route-refusal",
                    exclude_provider,
                },
                now,
            )
            .await;
        if switched {
            self.clear_pending_session_error(session_id);
        }
        switched
    }

    /// Read Broca's own account of a Broca worker's session error. The stream only says that a
    /// run finished with reason error, or carries the provider body as text; the run's
    /// `run.status.error` has Broca's typed class, status and message. A quota exhaustion is
    /// handled here; any other error continues down the generic path, with a bare
    /// "run finished with reason error" replaced by Broca's class and message.
    pub async fn broca_session_error(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        error: Option<String>,
        now: i64,
    ) -> BrocaSessionErrorOutcome {
        // A failed Broca stream retains status lookup, transcript and terminal
        // recovery futures even when it only needs a retry. Heap-allocate them
        // so polling the pending-error drain cannot overflow a Tokio worker stack.
        Box::pin(self.broca_session_error_inner(ports, session_id, error, now)).await
    }

    pub async fn broca_session_error_inner(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        error: Option<String>,
        now: i64,
    ) -> BrocaSessionErrorOutcome {
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            let class = error.as_deref().and_then(classify_retryable_session_error);
            return BrocaSessionErrorOutcome::Continue {
                error,
                class,
                response_deadline: false,
                run_failure: None,
            };
        };
        if !runs_on_llm_runner(&task) || task.task_state.as_deref() != Some("running") {
            let class = (!runs_on_llm_runner(&task))
                .then(|| error.as_deref().and_then(classify_retryable_session_error))
                .flatten();
            return BrocaSessionErrorOutcome::Continue {
                error,
                class,
                response_deadline: false,
                run_failure: None,
            };
        }
        let error_text = error.clone().unwrap_or_default();
        let run_finished =
            error_text.starts_with(crate::llm_runner_consumer::BROCA_RUN_FINISHED_WITH_REASON);
        let event_deadline = serde_json::from_str::<Value>(&error_text)
            .ok()
            .filter(crate::llm_runner_consumer::is_response_deadline);
        let snapshot = match Box::pin(self.llm_runner_status_snapshot_for_task_as(
            ports,
            &task,
            session_id,
            "session_error",
        ))
        .await
        {
            Ok(Some((_, snapshot))) => Some(snapshot),
            _ => None,
        };
        if self.runner_outage_for_task(&task) {
            return BrocaSessionErrorOutcome::Handled { terminal: false };
        }
        if snapshot.as_ref().is_some_and(|snapshot| {
            snapshot.runner_wait_at(now)
                || snapshot.is_account_limit_pause()
                || (snapshot.state == Some(LlmRunnerLineageRunState::Paused)
                    && matches!(
                        snapshot.pause_reason,
                        Some(
                            crate::llm_runner_consumer::LlmRunnerPauseReason::Restart
                                | crate::llm_runner_consumer::LlmRunnerPauseReason::Other(_)
                        )
                    ))
        }) {
            // A delayed stream error cannot turn a currently held run into a revive.
            self.clear_pending_session_error(session_id);
            return BrocaSessionErrorOutcome::Handled { terminal: false };
        }
        // The checks below read the error as a provider's or an account's.
        if heap_future(|| self.stop_declined_worker_send(ports, &task)).await {
            self.clear_pending_session_error(session_id);
            return BrocaSessionErrorOutcome::Handled { terminal: true };
        }
        if let Some(snapshot) = snapshot.as_ref() {
            if let Some(terminal) =
                heap_future(|| self.stop_declined_worker_run(ports, &task, session_id, snapshot))
                    .await
            {
                self.clear_pending_session_error(session_id);
                return BrocaSessionErrorOutcome::Handled { terminal };
            }
            if self.queue_spend_ended_run(&task, snapshot, now)
                || self.spend_move_cancel_pending(&task, snapshot)
            {
                self.clear_pending_session_error(session_id);
                return BrocaSessionErrorOutcome::Handled { terminal: false };
            }
            let abort_initiated = parse_llm_runner_run_state(&task).abort_initiated;
            if !abort_initiated
                && heap_future(|| self.settle_catalog_stop(ports, &task, session_id, snapshot))
                    .await
            {
                self.clear_pending_session_error(session_id);
                let terminal = self
                    .ctx
                    .store
                    .get_task(&task.background_task_id)
                    .ok()
                    .flatten()
                    .is_some_and(|task| task.recovery_state == "terminal");
                return BrocaSessionErrorOutcome::Handled { terminal };
            }
        }
        if let Some(refusal) = snapshot
            .as_ref()
            .and_then(|snapshot| broca_policy_refusal(&task, snapshot, now))
        {
            let terminal = self
                .terminalize_provider_policy_refusal(
                    ports,
                    &task,
                    session_id,
                    refusal,
                    snapshot
                        .as_ref()
                        .and_then(|snapshot| snapshot.run_id.as_deref()),
                    snapshot
                        .as_ref()
                        .and_then(|snapshot| snapshot.error.as_ref()),
                )
                .await;
            self.clear_pending_session_error(session_id);
            return BrocaSessionErrorOutcome::Handled { terminal };
        }
        if run_finished
            && snapshot
                .as_ref()
                .is_none_or(|snapshot| snapshot.error.as_ref().is_none_or(Value::is_null))
        {
            let live_run = snapshot
                .as_ref()
                .filter(|snapshot| snapshot.state == Some(LlmRunnerLineageRunState::Active))
                .and_then(|snapshot| snapshot.run_id.as_deref());
            if heap_future(|| self.error_is_of_an_earlier_run(session_id, live_run, now)).await {
                self.clear_pending_session_error(session_id);
                return BrocaSessionErrorOutcome::Handled { terminal: false };
            }
            if let Some(outcome) =
                heap_future(|| self.recover_streamed_policy_refusal(ports, &task, session_id, now))
                    .await
            {
                return outcome;
            }
        }
        if let Some(snapshot) = snapshot.as_ref() {
            let provider = task
                .owner_provider_id
                .as_deref()
                .unwrap_or(prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER);
            // Infrastructure endings own their recovery, not the generic provider retry
            // budget. In particular an admission refusal may have no recorded send to replay.
            if (snapshot.state == Some(LlmRunnerLineageRunState::Interrupted)
                && (snapshot
                    .error
                    .as_ref()
                    .is_some_and(crate::llm_runner_consumer::is_previous_process_ended_unsealed)
                    || snapshot.reason.as_deref()
                        == Some(crate::llm_runner_consumer::provider_message::SCOPE_ENDED))
                || snapshot.state == Some(LlmRunnerLineageRunState::Error)
                    && (broca_admission_refusal(snapshot).is_some()
                        || snapshot.error.as_ref().is_some_and(
                            crate::llm_runner_consumer::provider_message::is_runner_resume_refusal,
                        )
                        || snapshot
                            .error
                            .as_ref()
                            .and_then(|error| {
                                crate::routing_wait::mason_run_wait(
                                    error,
                                    snapshot.awaits.as_ref(),
                                    now,
                                )
                            })
                            .is_some_and(|wait| wait.reason != "account_limit_exhausted")))
                && self
                    .handle_broca_terminal_status(ports, &task, session_id, provider, snapshot, now)
                    .await
            {
                self.clear_pending_session_error(session_id);
                let terminal = self
                    .ctx
                    .store
                    .get_task(&task.background_task_id)
                    .ok()
                    .flatten()
                    .is_some_and(|task| task.recovery_state == "terminal");
                return BrocaSessionErrorOutcome::Handled { terminal };
            }
            if snapshot.resource_limit_end().is_some()
                && self
                    .handle_broca_terminal_status(ports, &task, session_id, provider, snapshot, now)
                    .await
            {
                self.clear_pending_session_error(session_id);
                return BrocaSessionErrorOutcome::Handled { terminal: true };
            }
            if self
                .handle_broca_context_overflow(ports, &task, session_id, provider, snapshot, now)
                .await
                || self
                    .handle_broca_output_ceiling(ports, &task, session_id, provider, snapshot, now)
                    .await
            {
                self.clear_pending_session_error(session_id);
                let terminal = self
                    .ctx
                    .store
                    .get_task(&task.background_task_id)
                    .ok()
                    .flatten()
                    .is_some_and(|task| task.recovery_state == "terminal");
                return BrocaSessionErrorOutcome::Handled { terminal };
            }
        }
        let run_error = snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.error.clone())
            .filter(|error| !error.is_null())
            .or_else(|| event_deadline.clone().filter(|_| snapshot.is_none()));
        // An unreadable status cannot show that the current run is fine, so it counts as failed.
        let run_failed = snapshot.as_ref().is_none_or(|snapshot| {
            run_error.is_some() || snapshot.state == Some(LlmRunnerLineageRunState::Error)
        });
        let text_quota = crate::llm_runner_consumer::broca_quota_exhaustion(
            &Value::String(error_text.clone()),
            now,
        );
        let generic = run_finished || event_deadline.is_some();
        let provider_retry_replaced =
            broca_provider_retry(&task)
                .pending
                .as_ref()
                .is_some_and(|wait| {
                    parse_llm_runner_run_state(&task).status_run_id() != Some(wait.run_id.as_str())
                });
        let admission_retry_replaced = broca_interrupt_resume_state(task.progress_json.as_deref())
            .resumes
            .last()
            .is_some_and(|resume| {
                resume.cause.kind == BROCA_ADMISSION_REFUSAL_KIND
                    && parse_llm_runner_run_state(&task).status_run_id()
                        != Some(resume.run_id.as_str())
            });
        if !run_failed
            && (generic || text_quota.is_some() || provider_retry_replaced)
            && (!route_switches(&task).is_empty()
                || session_error_auto_resume_state(task.progress_json.as_deref())
                    .stream_cut_auto_resumes
                    > 0
                || broca_interrupt_resume_state(task.progress_json.as_deref())
                    .last_output_ceiling_run_id
                    .is_some()
                || admission_retry_replaced
                || provider_retry_replaced)
        {
            // The failed run was already replaced by a route switch or recovery and the
            // current run is fine: this is the late echo of the abandoned run, not a new failure.
            self.clear_pending_session_error(session_id);
            return BrocaSessionErrorOutcome::Handled { terminal: false };
        }
        if let Some(error) = run_error.as_ref() {
            if let Some(snapshot) = snapshot.as_ref() {
                self.report_credential_refusal(&task, snapshot, error).await;
            }
        }
        let auth_selection = snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.auth_selection.clone());
        let quota = run_error
            .as_ref()
            .and_then(|error| crate::llm_runner_consumer::broca_quota_exhaustion(error, now))
            .or_else(|| text_quota.filter(|_| run_failed))
            .map(|quota| quota.with_auth_selection(auth_selection.as_deref()));
        if let Some(quota) = quota {
            if self
                .handle_run_quota_exhaustion(
                    ports,
                    &task,
                    session_id,
                    &quota,
                    RunFailure::from_error(&task, run_error.as_ref()),
                    now,
                )
                .await
            {
                let terminal = self
                    .ctx
                    .store
                    .get_task(&task.background_task_id)
                    .ok()
                    .flatten()
                    .is_some_and(|task| task.recovery_state == "terminal");
                return BrocaSessionErrorOutcome::Handled { terminal };
            }
            return BrocaSessionErrorOutcome::Continue {
                error,
                class: None,
                response_deadline: false,
                run_failure: RunFailure::from_error(&task, run_error.as_ref()),
            };
        }
        let class = if run_failed
            && !snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.provider_refused())
        {
            match run_error.as_ref() {
                Some(run_error) => self.broca_stream_cut_class(&task, run_error).await,
                None => None,
            }
        } else {
            None
        };
        if class.is_none() {
            if let Some(snapshot) = snapshot
                .as_ref()
                .filter(|snapshot| snapshot.state == Some(LlmRunnerLineageRunState::Error))
            {
                let provider = task.owner_provider_id.as_deref().unwrap_or_default();
                if heap_future(|| {
                    self.handle_broca_terminal_status(
                        ports, &task, session_id, provider, snapshot, now,
                    )
                })
                .await
                {
                    self.clear_pending_session_error(session_id);
                    let terminal = self
                        .ctx
                        .store
                        .get_task(&task.background_task_id)
                        .ok()
                        .flatten()
                        .is_some_and(|task| task.recovery_state == "terminal");
                    return BrocaSessionErrorOutcome::Handled { terminal };
                }
            }
        }
        let response_deadline = class == Some(RetryableSessionErrorClass::StreamCut)
            && run_error
                .as_ref()
                .is_some_and(crate::llm_runner_consumer::is_response_deadline);
        let run_failure = run_failed
            .then(|| RunFailure::from_error(&task, run_error.as_ref()))
            .flatten();
        if run_failed {
            if let Some(described) = run_error
                .as_ref()
                .and_then(crate::llm_runner_consumer::describe_broca_run_error)
            {
                let run = parse_llm_runner_run_state(&task)
                    .status_run_id()
                    .unwrap_or("(run id not recorded)")
                    .to_string();
                return BrocaSessionErrorOutcome::Continue {
                    error: Some(format!(
                        "{} run {run} ended in error: {described}",
                        task.worker_placement().module
                    )),
                    class,
                    response_deadline,
                    run_failure,
                };
            }
        }
        BrocaSessionErrorOutcome::Continue {
            error,
            class,
            response_deadline,
            run_failure,
        }
    }

    async fn recover_streamed_policy_refusal(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        now: i64,
    ) -> Option<BrocaSessionErrorOutcome> {
        use prefrontal_core::manager::provider_policy::ProviderPolicyRefusal;

        // The run_finished event names the ended run but may omit its error. The
        // session status can still say active, so read the result of that exact run.
        let state = parse_llm_runner_run_state(task);
        let run = state
            .control_terminal_run_id
            .as_deref()
            .filter(|run| state.status_run_id() == Some(*run))?;
        let consumer = self
            .llm_runner_consumer_for_session(session_id)
            .await
            .ok()?;
        let root = crate::llm_runner_consumer::task_project_root(&self.ctx.project_root, task);
        let result = crate::bus::broca_run_events::read_as(
            "session_error",
            consumer.run_result(&root, session_id, run),
        )
        .await
        .ok()?;
        if result.run_id != run || result.state != LlmRunnerLineageRunState::Error {
            return None;
        }
        let error = result.error.as_ref()?;
        let refusal = ProviderPolicyRefusal::from_error(&task_model_provider(task)?, error, now)?;

        // A new prompt may have started another run while we fetched the ended run's
        // result. Do not apply the old failure to the new run.
        let fresh = self
            .ctx
            .store
            .get_task_by_session(session_id)
            .ok()
            .flatten()?;
        let current = parse_llm_runner_run_state(&fresh);
        if fresh.background_task_id != task.background_task_id
            || fresh.task_state.as_deref() != Some("running")
            || current.status_run_id() != Some(run)
            || current.current_run_id() != Some(run)
            || current.control_terminal_run_id.as_deref() != Some(run)
        {
            self.clear_pending_session_error(session_id);
            return Some(BrocaSessionErrorOutcome::Handled { terminal: false });
        }
        let terminal = self
            .terminalize_provider_policy_refusal(
                ports,
                &fresh,
                session_id,
                refusal,
                Some(run),
                Some(error),
            )
            .await;
        self.clear_pending_session_error(session_id);
        Some(BrocaSessionErrorOutcome::Handled { terminal })
    }

    /// Record the refusal with the work item and the task. A retry then leaves this provider out.
    pub(super) fn record_policy_refusal(
        &self,
        task: &ManagerTaskRecord,
        refusal: &prefrontal_core::manager::provider_policy::ProviderPolicyRefusal,
    ) -> Result<(), String> {
        if let Some(item) = self
            .ctx
            .store
            .work_item_for_execution(&task.background_task_id)
            .map_err(|error| error.to_string())?
        {
            self.ctx.store.record_work_policy_refusal(&item, refusal)?;
        }
        if !self.persist_progress_key(
            &task.background_task_id,
            prefrontal_core::manager::provider_policy::PROGRESS_KEY,
            Some(json!(refusal)),
            refusal.refused_at,
        ) {
            return Err("policy-refusal progress could not be recorded".into());
        }
        Ok(())
    }

    pub async fn terminalize_provider_policy_refusal(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        refusal: prefrontal_core::manager::provider_policy::ProviderPolicyRefusal,
        blocked_run: Option<&str>,
        error: Option<&Value>,
    ) -> bool {
        use prefrontal_core::manager::provider_policy::PROVIDER_POLICY_REFUSAL;
        if self
            .continue_after_blocked_reply(ports, task, session_id, blocked_run, &refusal)
            .await
        {
            return false;
        }
        // Record routing evidence before minting the failure wake. If storage is
        // unavailable, leave the task running so a later observation retries the write.
        let recorded = self.record_policy_refusal(task, &refusal);
        if let Err(error) = recorded {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] could not persist provider policy refusal: {error}"
            );
            return false;
        }
        let detail = error
            .and_then(crate::llm_runner_consumer::describe_broca_run_error)
            .unwrap_or_else(|| "final step finish reason content_filter".into());
        let run_state = parse_llm_runner_run_state(task);
        let run = run_state.status_run_id().unwrap_or("(run id not recorded)");
        self.terminalize_session_failure(
            ports,
            session_id,
            TaskTransitionEvent::SessionError,
            PROVIDER_POLICY_REFUSAL,
            Some(format!(
                "provider_policy_refusal: provider {}: {} in run {run} ({detail}); {}",
                refusal.provider,
                refusal.provider_code,
                crate::llm_runner_consumer::provider_refusal_reason(&refusal.provider)
            )),
            RunFailure::from_error(task, error),
        )
        .await
    }

    pub async fn broca_stream_cut_class(
        &self,
        task: &ManagerTaskRecord,
        error: &Value,
    ) -> Option<RetryableSessionErrorClass> {
        // Named mid-stream failures already prove the cut. A generic HTTP 200 provider
        // error or a transport failure without stream context needs an unfinished step.
        if crate::llm_runner_consumer::broca_stream_cut(error, false) {
            return Some(RetryableSessionErrorClass::StreamCut);
        }
        // The classifier is also nested inside the error drain. Heap-allocate the
        // transcript future so both paths fit the runtime worker's bounded stack.
        let unfinished_step = Box::pin(Box::pin(
            self.liveness_transcript_as(task, "stream_cut_classify"),
        ))
        .await
        .is_some_and(|messages| {
            newest_assistant_message(&messages).is_some_and(|message| {
                message.completed_at.is_none()
                    && !message.parts.iter().any(|part| {
                        matches!(
                            part,
                            prefrontal_core::manager::canonical::CanonicalPart::TurnEnd { .. }
                        )
                    })
            })
        });
        crate::llm_runner_consumer::broca_stream_cut(error, unfinished_step)
            .then_some(RetryableSessionErrorClass::StreamCut)
    }

    /// Automatic error recovery also accepts a retained terminal run as an existing
    /// session. Explicit owner prompts use session-only status below instead.
    pub async fn revival_session_status(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
        directory: Option<&str>,
    ) -> HostStatusProbe {
        let probe = self
            .session_status_for_provider(ports, session_id, provider_id, directory)
            .await;
        if !matches!(probe, HostStatusProbe::Gone)
            || is_substrate_owner(provider_id) != Some(WorkerSubstrate::Broca)
        {
            return probe;
        }
        match Box::pin(
            self.llm_runner_status_snapshot_for_task_as(ports, task, session_id, "revival"),
        )
        .await
        {
            Ok(Some((CanonicalStatus::Terminal { .. }, snapshot)))
                if snapshot.state != Some(LlmRunnerLineageRunState::Unknown) =>
            {
                HostStatusProbe::Idle
            }
            _ => probe,
        }
    }

    pub async fn prompt_follow_up_status(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> PromptSessionStatus {
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            assert!(
                !self.ctx.store.writer_is_held_for_test(),
                "follow-up runner status ran inside the store writer"
            );
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        let mut backoff = Duration::from_millis(250);
        loop {
            let mut status = match tokio::time::timeout_at(
                deadline,
                self.prompt_revival_session_status(ports, task),
            )
            .await
            {
                Ok(status) => status,
                Err(_) => {
                    let mut status = PromptSessionStatus::from_probe(HostStatusProbe::Unconfirmed);
                    status.read_error = Some(crate::llm_runner_consumer::PromptStatusReadError {
                        retryable: false,
                        session_gone: false,
                        reason: "runner status preflight timed out after 120 seconds".into(),
                    });
                    return status;
                }
            };
            // Only failed transport/availability reads are retried. A real status or a
            // definite refusal must never be turned into another attempt to send.
            if !status
                .read_error
                .as_ref()
                .is_some_and(|error| error.retryable)
            {
                return status;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining <= backoff {
                tokio::time::sleep(remaining).await;
                if let Some(error) = status.read_error.as_mut() {
                    error.reason = format!(
                        "{} (status preflight retry budget exhausted after 120 seconds)",
                        error.reason
                    );
                }
                return status;
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(5));
        }
    }

    pub async fn prompt_revival_session_status(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> PromptSessionStatus {
        self.prompt_session_status(ports, task).await
    }

    /// Shared by show and prompt: only the session's current owner can prove activity.
    /// Per-run history remains useful for failure reporting, but cannot veto a continuation.
    pub async fn prompt_session_status(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> PromptSessionStatus {
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            assert!(
                !self.ctx.store.writer_is_held_for_test(),
                "prompt runner status ran inside the store writer"
            );
        }
        let session = task.session_id.as_deref().unwrap_or_default();
        let provider = task.owner_provider_id.as_deref().unwrap_or_default();
        #[cfg(any(test, feature = "test-support"))]
        if let Some(probe) = *self
            .prompt_status_override
            .lock()
            .expect("prompt status override poisoned")
        {
            return PromptSessionStatus::from_probe(probe);
        }
        if is_substrate_owner(provider) != Some(WorkerSubstrate::Broca) {
            return PromptSessionStatus::from_probe(
                self.session_status_for_provider(
                    ports,
                    session,
                    provider,
                    task_session_directory(task).as_deref(),
                )
                .await,
            );
        }
        match Box::pin(self.llm_runner_session_status_for_prompt(task, session)).await {
            Ok(snapshot) => {
                let probe = match snapshot.state {
                    Some(
                        LlmRunnerLineageRunState::Active
                        | LlmRunnerLineageRunState::Paused
                        | LlmRunnerLineageRunState::TransformUnavailable,
                    ) => HostStatusProbe::Active,
                    None | Some(LlmRunnerLineageRunState::Unknown) => HostStatusProbe::Unconfirmed,
                    _ => HostStatusProbe::Idle,
                };
                let activity = if let Some(wait) = snapshot.spending_wait_pause() {
                    crate::llm_runner_consumer::spending_wait_pause_label(wait).to_owned()
                } else if let Some(label) = snapshot.limit_pause_label() {
                    label
                } else if snapshot.state == Some(LlmRunnerLineageRunState::TransformUnavailable) {
                    "waiting for a transform".to_string()
                } else if snapshot.state == Some(LlmRunnerLineageRunState::Paused) {
                    format!("paused ({:?})", snapshot.pause_reason)
                } else if let Some(step) = snapshot.step.as_ref() {
                    format!("model step {} (attempt {})", step.step_id, step.attempt)
                } else {
                    "running; runner did not expose a current step".to_string()
                };
                PromptSessionStatus {
                    probe,
                    run_id: snapshot.run_id,
                    activity,
                    read_error: None,
                }
            }
            Err(error) => {
                let mut status = PromptSessionStatus::from_probe(HostStatusProbe::Unconfirmed);
                status.read_error = Some(error);
                status
            }
        }
    }

    pub async fn refresh_work_show_prompt_status(&self, ports: &dyn WorkPorts, shown: &mut Value) {
        if shown
            .pointer("/waiting_on_you/resumeAction")
            .and_then(Value::as_str)
            != Some("prompt")
        {
            return;
        }
        // The overflowed session's status does not matter: a prompt never goes to it.
        if shown.pointer("/waiting_on_you/freshSession").is_some()
            || shown
                .pointer("/waiting_on_you/unpreservedWorktree")
                .is_some()
        {
            return;
        }
        let Some(id) = shown
            .pointer("/waiting_on_you/blockingRow")
            .and_then(Value::as_str)
        else {
            return;
        };
        let Ok(Some(task)) = self.ctx.store.get_task(id) else {
            return;
        };
        let status = match tokio::time::timeout(
            Duration::from_secs(2),
            self.prompt_session_status(ports, &task),
        )
        .await
        {
            Ok(status) => status,
            Err(_) => PromptSessionStatus::from_probe(HostStatusProbe::Unconfirmed),
        };
        if status.probe == HostStatusProbe::Idle {
            return;
        }
        let action = match status.probe {
            HostStatusProbe::Active => "steer",
            HostStatusProbe::Gone => "session_missing",
            _ => "status_unconfirmed",
        };
        let id = shown
            .pointer("/item/id")
            .and_then(Value::as_str)
            .unwrap_or(&task.background_task_id);
        shown["waiting_on_you"] = json!({"action": action,
            "nextInvocation": format!("work({{action: {:?}, id: {:?}, prompt: \"<continuation>\"}})", if status.probe == HostStatusProbe::Gone { "run" } else { "prompt" }, id)});
        status.annotate(&mut shown["waiting_on_you"]);
    }

    /// Eagerly dispatch a just-recorded prompt intent within the caller's reply budget. The intent is
    /// already durable (claim_resume/claim_follow_up inserted it in the state CAS), so timing out only
    /// detaches this eager attempt; the spawned tail and the reconciler both redrive the same id.
    /// A completed attempt is classified from the durable row because only the store can distinguish
    /// a delivered effect from a terminal host refusal after reconciliation settles it.
    pub async fn eager_dispatch_prompt_intent_with_budget(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        effect_id: String,
        provider_id: String,
        task_id: String,
        timeout_reply: Value,
        deadline: Instant,
        guard: PromptGuard,
        parent_context: Option<prefrontal_core::manager::store::ParentContextUpdate>,
    ) -> PromptDeliveryDisposition {
        let rt = Arc::clone(self);
        let rt_ports = ports.clone();
        let dispatch_effect = effect_id.clone();
        let watch_effect = effect_id.clone();
        let watch_task = task_id.clone();
        let context_runtime = Arc::clone(self);
        let mut handle = tokio::spawn(async move {
            rt.eager_dispatch_intent(rt_ports.as_ref(), &dispatch_effect, &provider_id)
                .await;
        });
        match tokio::time::timeout(remaining_reply_budget(deadline), &mut handle).await {
            Ok(Ok(())) => self.prompt_delivery_disposition(&effect_id),
            Ok(Err(join)) => PromptDeliveryDisposition::Unreadable {
                error: format!("eager dispatch panicked: {join}"),
            },
            Err(_) => {
                tokio::spawn(async move {
                    let _guard = guard;
                    if let Err(join) = handle.await {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] detached prompt dispatch {watch_effect} for {watch_task} panicked: {join}"
                        );
                    } else if let Some(context) = parent_context {
                        if !matches!(
                            context_runtime.prompt_delivery_disposition(&watch_effect),
                            PromptDeliveryDisposition::Terminal { .. }
                        ) {
                            context_runtime.refresh_accepted_prompt_parent(
                                &watch_task,
                                &context,
                                &json!({"ok":true}),
                            );
                        }
                    }
                });
                PromptDeliveryDisposition::TimedOut {
                    reply: timeout_reply,
                }
            }
        }
    }

    pub fn prompt_delivery_disposition(&self, effect_id: &str) -> PromptDeliveryDisposition {
        let intent = match self.ctx.store.get_intent(effect_id) {
            Ok(Some(intent)) => intent,
            Ok(None) => {
                return PromptDeliveryDisposition::Unreadable {
                    error: format!("intent {effect_id} was missing after eager dispatch"),
                }
            }
            Err(error) => {
                return PromptDeliveryDisposition::Unreadable {
                    error: format!("intent {effect_id} read failed: {error}"),
                }
            }
        };
        match intent.status {
            EffectStatus::Completed => PromptDeliveryDisposition::Delivered,
            EffectStatus::WaitingOnRun => match intent.waiting_run_id() {
                Some(run_id) => PromptDeliveryDisposition::WaitingOnRun { run_id },
                None => PromptDeliveryDisposition::Unreadable {
                    error: "waiting steer has no run id".into(),
                },
            },
            // NotSent is the reconciler's retryable arm (nothing reached the host); the
            // durable intent will be redriven, so the receipt is pending, not unverified.
            EffectStatus::SentPending | EffectStatus::OutcomeUnknown | EffectStatus::NotSent => {
                PromptDeliveryDisposition::Pending
            }
            EffectStatus::Terminal => PromptDeliveryDisposition::Terminal {
                code: intent.error_code.unwrap_or_else(|| "terminal".to_string()),
                detail: intent.error_json.or(intent.terminal_reason),
            },
            EffectStatus::Superseded => PromptDeliveryDisposition::Unreadable {
                error: format!(
                    "intent {effect_id} was superseded before prompt delivery could be verified"
                ),
            },
        }
    }

    /// Eagerly dispatch a just-recorded prompt intent (one synchronous reconcile attempt), reusing the
    /// same seam as finalization intents; a non-resolving outcome is left for the reconciler to redrive.
    pub async fn eager_dispatch_intent(
        &self,
        ports: &dyn WorkPorts,
        effect_id: &str,
        provider_id: &str,
    ) {
        #[cfg(any(test, feature = "test-support"))]
        {
            let delay_ms = self.prompt_eager_dispatch_delay_ms.load(Ordering::Relaxed);
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
        }
        let Ok(Some(intent)) = self.ctx.store.get_intent(effect_id) else {
            return;
        };
        // Status polling can still see a pending steer after its intent failed.
        // Do not execute it again after the terminal refusal has been recorded.
        if intent.effect_type == "prompt_session" && intent.status == EffectStatus::Terminal {
            return;
        }
        if self.pause_blocks_intent(&intent) {
            return;
        }
        #[cfg(any(test, feature = "test-support"))]
        if intent.effect_type == "prompt_session" {
            self.prompt_dispatches
                .lock()
                .unwrap()
                .push(effect_id.to_string());
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(outcome) = self
            .dispatch_outcome_override
            .lock()
            .expect("dispatch outcome override poisoned")
            .clone()
        {
            let probed = crate::redrive_probe::map_redrive_outcome(outcome);
            let action = decide_reconcile(&intent, &probed, now_ms(), &ReconcileBackoff::default());
            let _ = apply_action(self.ctx.store.as_ref(), &intent, action, now_ms());
            return;
        }
        if is_substrate_owner(provider_id).is_some() {
            ports.dispatch_recorded_substrate_intent(&intent).await;
        }
    }
}
