use super::{WorkService, SPEND_LIMIT_MOVE};
use crate::llm_runner_consumer::service_items::{
    route_identity_for_task, routing_select_input, selected_model_json, task_route_completion,
};
use crate::llm_runner_consumer::spend_limit::{
    worker_restriction, WORKER_RESTRICTION, WORKER_SPEND_CONTINUATION,
};
use crate::llm_runner_consumer::{
    task_project_root, LlmRunnerCancelOutcome, LlmRunnerLineageRunState,
};
use crate::routing_cooldown::{
    decode_routing_context, persist_selection_project, task_recorder, DecisionSurface,
    PinOnlySelection,
};
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::work_run_state::{parse_llm_runner_run_state, worker_substrate};
use crate::worker_liveness::service_items::worker_nudge_payload;
use prefrontal_core::effects::types::{EffectIntent, RecordIntentInput};
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::{
    ManagerTaskStore, TaskTransitionEvent, BROCA_SUBSTRATE_OWNER,
    SPEND_CONTINUATION_MODEL_UNAVAILABLE,
};
use prefrontal_core::work_graph::WorkGraphStore;
use serde_json::{json, Value};

struct SpendPinRefusal {
    route: String,
    cause: String,
}

/// Whether the stored routing names a send or launch that waits at a limit on the first model.
pub(crate) fn waits_at_spend_limit(routing: Option<&str>) -> bool {
    routing.is_some_and(|routing| {
        routing.contains("\"spendWaitingSend\"") || routing.contains("\"spendWaitingLaunch\"")
    })
}

impl WorkService {
    pub(super) fn remember_pending_spend_restriction(
        &self,
        task: &ManagerTaskRecord,
        launch_routing: &Value,
        now: i64,
    ) {
        let Some(model) = task.model_json.as_deref() else {
            return;
        };
        let mut routing = decode_routing_context(task.routing_json.as_deref());
        if !launch_routing[WORKER_RESTRICTION].is_object()
            || worker_restriction(&routing)
                .is_some_and(|restriction| restriction.cost_at(now.max(0) as u64).is_some())
        {
            return;
        }
        for key in [
            WORKER_RESTRICTION,
            "spendFallbackModel",
            "spendFallbackRoute",
        ] {
            routing[key] = launch_routing[key].clone();
        }
        // The move has not selected yet. If the person or head explicitly pauses the worker,
        // the refusal can start a move again after they resume it.
        routing[WORKER_RESTRICTION]["switch_attempts"] = json!(0);
        let _ = self.ctx.store.set_live_task_model_and_routing(
            &task.background_task_id,
            model,
            &routing.to_string(),
            task.row_version,
            now,
        );
    }

    pub(crate) fn spend_move_cancel_pending(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
    ) -> bool {
        snapshot.state == Some(LlmRunnerLineageRunState::Cancelled)
            && snapshot.run_id.as_deref().is_some_and(|run| {
                self.ctx
                    .store
                    .latest_spend_model_move(&task.background_task_id, false)
                    .ok()
                    .flatten()
                    .and_then(|id| self.ctx.store.get_intent(&id).ok().flatten())
                    .and_then(|intent| serde_json::from_str::<Value>(&intent.payload_json).ok())
                    .is_some_and(|payload| payload["cancelRun"].as_str() == Some(run))
            })
    }

    pub(crate) fn inherit_worker_spend_restriction(
        &self,
        params: &mut Value,
        item: Option<&str>,
        id: &str,
    ) {
        let Some(item) = item else {
            return;
        };
        if !params["routing"].is_object()
            || !params["routing"]["modelPin"].is_null()
            || params["routing"][WORKER_RESTRICTION].is_object()
        {
            return;
        }
        let previous = params["continueFrom"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| {
                self.ctx
                    .store
                    .executions(item)
                    .ok()?
                    .into_iter()
                    .rev()
                    .find(|task| task != id)
            });
        let Some(previous) = previous.and_then(|id| self.ctx.store.get_task(&id).ok().flatten())
        else {
            return;
        };
        let routing = decode_routing_context(previous.routing_json.as_deref());
        if routing[WORKER_RESTRICTION].is_object() {
            for key in [
                WORKER_RESTRICTION,
                "spendFallbackModel",
                "spendFallbackRoute",
            ] {
                params["routing"][key] = routing[key].clone();
            }
        }
    }

    pub(super) async fn ensure_spend_continuation(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        move_intent: &EffectIntent,
        move_payload: &Value,
        hold: Option<i64>,
        now: i64,
    ) -> bool {
        let (Some(effect_id), Some(session)) = (
            move_payload["continuation"].as_str(),
            task.session_id.as_deref(),
        ) else {
            return false;
        };
        if self
            .ctx
            .store
            .get_intent(effect_id)
            .ok()
            .flatten()
            .is_some()
        {
            if let Some(refused) = move_payload["refusedEffect"].as_str() {
                let _ = self.ctx.store.supersede_intent(refused, now);
            }
            return true;
        }
        let refused = move_payload["refusedEffect"].as_str();
        let mut prompt = if let Some(refused) = refused {
            // A rejected admission did not deliver the brief. Send it once under a new ID.
            let Some(prompt) = self
                .ctx
                .store
                .get_intent(refused)
                .ok()
                .flatten()
                .and_then(|intent| serde_json::from_str::<Value>(&intent.payload_json).ok())
            else {
                return false;
            };
            prompt
        } else {
            let Ok(prompt) = worker_nudge_payload(
                task,
                session,
                "Your last step was stopped at a spending limit. Go on where you stopped: your files and everything above are as you left them. Don't repeat edits or commands that already ran; if you aren't sure whether the last one did, check first.",
            ) else {
                return false;
            };
            prompt
        };
        prompt[WORKER_SPEND_CONTINUATION] = json!(true);
        if let Some(frozen) = prompt
            .get_mut("broca_frozen_request")
            .and_then(Value::as_object_mut)
        {
            frozen.remove("route_decision_id");
        }
        if ports
            .apply_worker_prompt_context("prompt_session", &mut prompt)
            .is_err()
        {
            return false;
        }
        let routing = &move_payload["launch"]["routing"];
        let Some(mut model) = task.model_json.clone() else {
            return false;
        };
        let mut current = decode_routing_context(task.routing_json.as_deref());
        if current["spendWaitingSend"].as_str() != Some(effect_id) {
            match Box::pin(self.select_first_spend_model(
                task,
                move_intent,
                move_payload,
                &mut current,
                now,
            ))
            .await
            {
                Some(Ok(chosen)) => model = chosen,
                Some(Err(refusal)) => {
                    Box::pin(self.fail_spend_continuation(
                        ports,
                        task,
                        move_intent,
                        move_payload,
                        hold,
                        refusal,
                        now,
                    ))
                    .await;
                    return false;
                }
                None => return false,
            }
        }
        if routing[WORKER_RESTRICTION].is_object() {
            for key in [
                WORKER_RESTRICTION,
                "spendFallbackModel",
                "spendFallbackRoute",
            ] {
                current[key] = routing[key].clone();
            }
        }
        if matches!(
            self.ctx.store.task_hold(&task.background_task_id),
            Ok(Some(prefrontal_core_store::TaskHold::Explicit)) | Err(_)
        ) {
            return false;
        }
        current["spendWaitingSend"] = json!(effect_id);
        if current.to_string() != task.routing_json.as_deref().unwrap_or_default()
            && !matches!(
                self.ctx.store.set_live_task_model_and_routing(
                    &task.background_task_id,
                    &model,
                    &current.to_string(),
                    task.row_version,
                    now,
                ),
                Ok(TaskCasOutcome::Applied { .. })
            )
        {
            return false;
        }
        let input = RecordIntentInput {
            effect_id: effect_id.into(),
            task_id: Some(task.background_task_id.clone()),
            effect_type: "prompt_session".into(),
            target_session: Some(session.into()),
            owner_provider: task
                .owner_provider_id
                .clone()
                .unwrap_or_else(|| BROCA_SUBSTRATE_OWNER.into()),
            intent_epoch: 0,
            transport: Some("in_process".into()),
            payload_json: prompt.to_string(),
            reconcile_deadline: None,
        };
        if self
            .ctx
            .store
            .record_routing_retry_effect(&input, SPEND_LIMIT_MOVE, "{}", now, now)
            .is_err()
        {
            return false;
        }
        if let Some(refused) = refused {
            let _ = self.ctx.store.supersede_intent(refused, now);
        }
        true
    }

    async fn select_first_spend_model(
        &self,
        task: &ManagerTaskRecord,
        intent: &EffectIntent,
        payload: &Value,
        current: &mut Value,
        now: i64,
    ) -> Option<Result<String, SpendPinRefusal>> {
        let original = &payload["launch"]["routing"];
        let route = original["spendFallbackRoute"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| route_identity_for_task(task).map(|route| route.route_key))?;
        let frozen: Value = if original["spendFallbackModel"].is_object() {
            original["spendFallbackModel"].clone()
        } else {
            serde_json::from_str(task.model_json.as_deref()?).ok()?
        };
        let mut input = routing_select_input(
            current,
            Some(task.background_task_id.clone()),
            payload["itemId"].as_str().map(str::to_owned),
            task.parent_session_id.clone(),
            task_route_completion(task),
        )?;
        // The original decision can expire during a long run. A fresh decision without
        // the restriction may admit this exact model, never a different paid route.
        let mut pin = json!({"model":route});
        if let Some(variant) = frozen.get("variant") {
            pin["variant"] = variant.clone();
        }
        input.pin = Some(pin);
        input.pin_fallback = None;
        input.cost = None;
        if let Some(substrate) = worker_substrate(task) {
            input.run_on(substrate);
        }
        let recorder = task_recorder(&self.ctx.route_cooldown_recorder, task);
        let probes = intent.reconcile_attempts;
        let selected = match recorder.select_route_pin_only(input).await {
            Ok(PinOnlySelection::Admitted(selected)) if selected.selected.route_key == route => {
                selected
            }
            Ok(PinOnlySelection::Rejected(refusal)) => {
                let retry_at = refusal
                    .until_ms
                    .map(|reset| {
                        let at = if reset <= now {
                            crate::routing_wait::account_recheck_at(now, i64::MAX, probes)
                        } else {
                            reset
                        };
                        at.min(now.saturating_add(crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS))
                    })
                    .or_else(|| {
                        crate::routing_wait::mason_account_wait(&refusal.cause, None, now, probes)
                            .map(|wait| wait.next_recheck_at(now))
                    })
                    .or_else(|| {
                        // Routing can know that an account is temporarily out of quota
                        // without knowing when the quota resets.
                        (crate::routing_wait::account_refusal_code(&refusal.cause)
                            || refusal.cause == "quota_exhausted")
                            .then(|| crate::routing_wait::account_recheck_at(now, i64::MAX, probes))
                    });
                if let Some(at) = retry_at {
                    let _ = self.ctx.store.reschedule_reconcile(&intent.effect_id, at);
                    return None;
                }
                return Some(Err(SpendPinRefusal {
                    route,
                    cause: refusal.cause,
                }));
            }
            Err(error) => {
                if let Some(wait) = crate::routing_wait::mason_selection_wait(&error, now, probes)
                    .or_else(|| {
                        crate::routing_wait::RoutingWait::select_after(
                            &error,
                            now,
                            i64::MAX,
                            probes,
                        )
                    })
                {
                    let _ = self
                        .ctx
                        .store
                        .reschedule_reconcile(&intent.effect_id, wait.next_recheck_at(now));
                    return None;
                }
                let cause = crate::routing_cooldown::v1_select_refusal(&error)
                    .map(|refusal| {
                        refusal.detail["reason"]
                            .as_str()
                            .unwrap_or(refusal.code.as_str())
                            .to_owned()
                    })
                    .unwrap_or(error);
                return Some(Err(SpendPinRefusal { route, cause }));
            }
            Ok(_) => {
                return Some(Err(SpendPinRefusal {
                    route,
                    cause: "frozen_model_changed".into(),
                }))
            }
        };
        let chosen = selected_model_json(&selected.selected);
        if !serde_json::from_str(&chosen)
            .is_ok_and(|model| crate::routing_report::frozen_model_matches(&frozen, &model))
        {
            return Some(Err(SpendPinRefusal {
                route,
                cause: "frozen_model_changed".into(),
            }));
        }
        persist_selection_project(current, &selected);
        if selected.decision_surface == DecisionSurface::V1 {
            self.ctx
                .store
                .routing_report_register_decision(
                    &selected.decision_id,
                    current["project_id"].as_str(),
                    now,
                )
                .ok()?;
        }
        current["decisionID"] = json!(selected.decision_id);
        current["decisionSurface"] = json!(selected.decision_surface);
        current["routeKey"] = json!(route);
        Some(Ok(chosen))
    }

    #[allow(clippy::too_many_arguments)]
    async fn fail_spend_continuation(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        intent: &EffectIntent,
        payload: &Value,
        hold: Option<i64>,
        refusal: SpendPinRefusal,
        now: i64,
    ) {
        if !self
            .ctx
            .store
            .end_account_hold_for_model_move(&intent.effect_id, &task.background_task_id, hold, now)
            .unwrap_or(false)
        {
            return;
        }
        let SpendPinRefusal { route, cause } = refusal;
        let reset_at = worker_restriction(&payload["launch"]["routing"])
            .and_then(|restriction| restriction.resets_at_ms)
            .and_then(|at| i64::try_from(at).ok());
        let tried_free_model = payload["skipSelection"] != true;
        let others = if tried_free_model {
            "no other model could go on at no extra cost"
        } else {
            "it may not change to another model"
        };
        let reset = reset_at
            .map(|at| {
                format!(
                    " The spending limit resets at {}.",
                    prefrontal_core::utc_time::iso8601(at)
                )
            })
            .unwrap_or_default();
        let error = format!("The worker stopped at a spending limit. Its model {route} can't be used any more ({cause}), and {others}. Nothing starts again by itself. Its changes are saved: run the same work item again to continue from them, with another model if you want to pay for one.{reset}");
        let Ok(Some(tail)) = self
            .finalize_terminal_durable_at_row_version(
                ports,
                task,
                TaskTransitionEvent::SessionError,
                SPEND_CONTINUATION_MODEL_UNAVAILABLE,
                Some(error),
                false,
                false,
                false,
                Some(task.row_version),
                false,
            )
            .await
        else {
            return;
        };
        if let Some(refused) = payload["refusedEffect"].as_str() {
            let _ = self.ctx.store.supersede_intent(refused, now);
        }
        let _ = self
            .ctx
            .store
            .finish_unavailable_spend_move(&intent.effect_id, now);
        self.run_terminal_tail(ports, tail).await;
    }

    pub(super) async fn stop_waiting_spend_run(
        &self,
        task: &ManagerTaskRecord,
        intent: &EffectIntent,
        payload: &mut Value,
        saved_payload: &mut String,
        now: i64,
    ) -> bool {
        let Some(session) = task.session_id.as_deref() else {
            return false;
        };
        let state = parse_llm_runner_run_state(task);
        let run = payload["cancelRun"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| {
                let send = payload["continuation"].as_str()?;
                let run = state.status_run_id()?;
                (state.run_sends.get(run)?.send_id == send).then(|| run.to_owned())
            });
        let Some(run) = run else {
            // The retry only moves the identified waiting run, not a pending send or a later run.
            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
            return false;
        };
        let Ok(consumer) =
            Box::pin(self.llm_runner_consumer_for_placement(&task.worker_placement())).await
        else {
            return false;
        };
        let description = consumer.role_description(consumer.connection_epoch()).await;
        if !crate::llm_runner_consumer::spend_limit::may_end_run_waiting_at_limit(
            description.as_deref(),
        ) || !description.as_deref().is_some_and(|description| {
            crate::llm_runner_consumer::mode3_capability_advertised(description, "run_cancel")
        }) {
            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
            return false;
        }
        let root = task_project_root(&self.ctx.project_root, task);
        let Ok(status) = consumer.status_snapshot(&root, session, Some(&run)).await else {
            return false;
        };
        if status.run_id.as_deref() != Some(run.as_str()) {
            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
            return false;
        }
        let cancel_recorded = payload["cancelRun"].is_string();
        if status.is_spend_limit_pause() {
            if self.worker_is_paused(&task.background_task_id) {
                return false;
            }
            if !cancel_recorded {
                payload["cancelRun"] = json!(run);
                let updated = payload.to_string();
                if !self
                    .ctx
                    .store
                    .update_quota_move_payload(&intent.effect_id, saved_payload, &updated)
                    .unwrap_or(false)
                {
                    return false;
                }
                *saved_payload = updated;
            }
            // An approval between status and cancel may start one step; the successor still
            // receives the durable work, but not any unfinished result of that step.
            match consumer.cancel(&root, session, &run).await {
                Ok(LlmRunnerCancelOutcome::Stopped) => {}
                Ok(LlmRunnerCancelOutcome::AlreadyEnded { .. })
                | Ok(LlmRunnerCancelOutcome::Missed { .. }) => {
                    let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
                    return false;
                }
                Err(_) => return false,
            }
        } else if !(cancel_recorded && status.state == Some(LlmRunnerLineageRunState::Cancelled)) {
            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
            return false;
        }
        let Ok(result) = consumer.run_result(&root, session, &run).await else {
            return false;
        };
        if result.run_id != run {
            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
            return false;
        }
        if result.state == LlmRunnerLineageRunState::Cancelled {
            return true;
        }
        if crate::llm_runner_consumer::run_state_has_ended(Some(result.state)) {
            let _ = self.ctx.store.supersede_intent(&intent.effect_id, now);
        }
        false
    }

    pub(crate) fn clear_resumed_spend_restriction(
        &self,
        task: &ManagerTaskRecord,
        run: &str,
        now: i64,
    ) {
        if !waits_at_spend_limit(task.routing_json.as_deref()) {
            return;
        }
        let state = parse_llm_runner_run_state(task);
        if state.status_run_id() != Some(run) {
            return;
        }
        let Some(send) = state.run_sends.get(run) else {
            return;
        };
        let mut routing = decode_routing_context(task.routing_json.as_deref());
        if routing["spendWaitingSend"].as_str() != Some(&send.send_id)
            && routing["spendWaitingLaunch"] != true
        {
            return;
        }
        let (Some(model), Some(routing)) = (task.model_json.as_deref(), routing.as_object_mut())
        else {
            return;
        };
        for key in [
            WORKER_RESTRICTION,
            "spendWaitingSend",
            "spendWaitingLaunch",
            "spendFallbackModel",
            "spendFallbackRoute",
            "spendMoveFrom",
        ] {
            routing.remove(key);
        }
        let _ = self.ctx.store.set_live_task_model_and_routing(
            &task.background_task_id,
            model,
            &json!(routing).to_string(),
            task.row_version,
            now,
        );
    }
}
