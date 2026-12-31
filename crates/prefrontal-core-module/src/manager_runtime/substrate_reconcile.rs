use super::*;

impl ManagerRuntime {
    #[cfg(any(test, feature = "test-support"))]
    pub async fn reconcile_substrate_intent_for_test(&self, intent: &EffectIntent) {
        self.reconcile_substrate_intent(intent, now_ms(), &ReconcileBackoff::default())
            .await;
    }

    fn defer_reconcile_for_first_send_wait(
        &self,
        intent: &EffectIntent,
        wait: &crate::llm_runner_consumer::RunnerSendWait,
        now: i64,
        backoff: &ReconcileBackoff,
    ) {
        let next = now.saturating_add(backoff.delay_ms(intent.reconcile_attempts));
        let expiry = wait.expires_at_ms();
        let next = if now < expiry { next.min(expiry) } else { next };
        // The worker's first-send probe owns this pending submission. In
        // particular a missed deadline is runner unavailability, not proof
        // the queued prompt may be sent again or failed by effect redrive.
        let _ = self.store.reschedule_reconcile(&intent.effect_id, next);
    }

    pub fn reconcile_substrate_intent<'a>(
        &'a self,
        intent: &'a EffectIntent,
        now: i64,
        backoff: &'a ReconcileBackoff,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        // Giving up an account retry terminalizes the worker and dispatches its
        // abort through this same boundary. Erase the recursive future type.
        Box::pin(async move {
            let first_send = intent.effect_type == "prompt_session"
                && intent.effect_id.starts_with("initial-prompt-");
            let spend_continuation = intent.effect_id.starts_with("spend-model-move-")
                && intent.effect_id.ends_with("-continue");
            let mut adjusted_intent = None;
            if let Some(task) = intent
                .task_id
                .as_deref()
                .and_then(|id| self.store.get_task(id).ok().flatten())
            {
                if self
                    .work
                    .stop_declined_worker_send(self.work_context().ports, &task)
                    .await
                {
                    return;
                }
                if first_send {
                    let state = parse_llm_runner_run_state(&task);
                    if let Some(delay) = state.first_send_runner_wait_for_effect(&intent.effect_id)
                    {
                        if let Some(wait) = &delay.wait {
                            self.defer_reconcile_for_first_send_wait(intent, wait, now, backoff);
                            return;
                        }
                        if crate::llm_runner_consumer::settle_paused_prompt_from_run_record(
                            self.store.as_ref(),
                            intent,
                            now,
                        )
                        .unwrap_or(false)
                        {
                            return;
                        }
                        if let Some(deadline) =
                            intent.reconcile_deadline.filter(|_| delay.paused_ms > 0)
                        {
                            let mut adjusted = intent.clone();
                            adjusted.reconcile_deadline =
                                Some(deadline.saturating_add(delay.paused_ms));
                            adjusted_intent = Some(adjusted);
                        }
                    }
                }
                self.work
                    .reconcile_mason_account_pause(self.work_context().ports, &task, now)
                    .await;
                if !spend_continuation && self.work.queue_worker_model_move(&task, now) {
                    return;
                }
            }
            let intent = adjusted_intent.as_ref().unwrap_or(intent);
            if self
                .work
                .reconcile_refused_slot_send(self.work_context().ports, intent, now)
                .await
            {
                return;
            }
            let routing_wait =
                crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref())
                    .or_else(|| {
                        crate::routing_wait::RoutingWait::from_budget_context(Some(
                            &intent.payload_json,
                        ))
                    });
            if let Some(wait) = &routing_wait {
                if now >= wait.deadline {
                    let _ = self.store.resolve_reconciled_intent(
                        &intent.effect_id,
                        &IntentOutcome::Terminal {
                            error_code: Some(wait.reason.clone()),
                            error_json: Some(wait.expired_json()),
                        },
                        now,
                    );
                    if intent.effect_id.starts_with("account-reprobe-") {
                        if let Some(session) = intent.target_session.as_deref() {
                            let error: Value = serde_json::from_str(&wait.expired_json())
                                .expect("routing error JSON");
                            self.work
                                .terminalize_session(
                                    self.work_context().ports,
                                    session,
                                    TaskTransitionEvent::SessionError,
                                    crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED,
                                    error["message"].as_str().map(str::to_owned),
                                )
                                .await;
                        }
                    }
                    return;
                }
                if !wait.recheck_due(intent.next_reconcile_at, now) {
                    return;
                }
            }
            if self
                .work
                .hold_mason_finalization_nudge_intent(self.work_context().ports, intent)
                .await
            {
                return;
            }
            let payload: Value = match serde_json::from_str(&intent.payload_json) {
                Ok(v) => v,
                Err(_) => {
                    let _ = self.store.bump_reconcile(
                        &intent.effect_id,
                        now + backoff.delay_ms(intent.reconcile_attempts),
                    );
                    return;
                }
            };
            let consumer = match self
                .work
                .llm_runner_consumer_for_session(
                    intent
                        .target_session
                        .as_deref()
                        .or(intent.task_id.as_deref())
                        .unwrap_or_default(),
                )
                .await
            {
                Ok(c) => c,
                Err(_) => {
                    if first_send {
                        if let Some(task) = intent
                            .task_id
                            .as_deref()
                            .and_then(|id| self.store.get_task(id).ok().flatten())
                        {
                            if let Some(wait) = parse_llm_runner_run_state(&task)
                                .first_send_runner_wait_for_effect(&intent.effect_id)
                                .and_then(|delay| delay.wait.as_ref())
                            {
                                self.defer_reconcile_for_first_send_wait(
                                    intent, wait, now, backoff,
                                );
                                return;
                            }
                        }
                    }
                    if let Some(wait) = routing_wait.clone() {
                        let retry_at = now
                            .saturating_add(backoff.delay_ms(intent.reconcile_attempts))
                            .min(wait.next_recheck_at(now))
                            .min(wait.deadline);
                        let _ = self.store.defer_routing_effect(
                            &intent.effect_id,
                            intent.intent_epoch,
                            &wait.reason,
                            &wait.error_json(),
                            retry_at,
                        );
                        return;
                    }
                    let action = decide_reconcile(
                        intent,
                        &prefrontal_core::effects::ReconcileProbe::Unresolved,
                        now,
                        backoff,
                    );
                    let _ = apply_action(self.store.as_ref(), intent, action, now);
                    self.continue_cancel_worktree_cleanup_after_abort(intent);
                    return;
                }
            };
            let executor = self.work.llm_runner_effect_executor(consumer);
            let probed = match executor
                .execute_effect(
                    &intent.effect_id,
                    &intent.effect_type,
                    payload,
                    intent.transport.as_deref(),
                )
                .await
            {
                Ok((DispatchOutcome::Deferred { retry_at }, _)) => {
                    // Discovery has not attempted a send. Its retry clock must not
                    // consume attempts or expire the delivery-confirmation deadline.
                    let _ = self.store.reschedule_reconcile(&intent.effect_id, retry_at);
                    return;
                }
                Ok((outcome, _)) => crate::redrive_probe::map_redrive_outcome(outcome),
                Err(_) => prefrontal_core::effects::ReconcileProbe::Unresolved,
            };
            self.work
                .remember_refused_slot_prompt(intent.task_id.as_deref().unwrap_or(""));
            if let Some(task) = intent
                .task_id
                .as_deref()
                .and_then(|id| self.store.get_task(id).ok().flatten())
            {
                if first_send
                    && matches!(probed, prefrontal_core::effects::ReconcileProbe::Unresolved)
                {
                    if let Some(wait) = parse_llm_runner_run_state(&task)
                        .first_send_runner_wait_for_effect(&intent.effect_id)
                        .and_then(|delay| delay.wait.as_ref())
                    {
                        self.defer_reconcile_for_first_send_wait(intent, wait, now, backoff);
                        return;
                    }
                }
                if !spend_continuation && self.work.queue_worker_model_move(&task, now) {
                    return;
                }
            }
            if intent
                .task_id
                .as_deref()
                .and_then(|id| self.store.get_task(id).ok().flatten())
                .and_then(|task| crate::llm_runner_consumer::refused_send::read_slot_prompt(&task))
                .is_some_and(|prompt| {
                    prompt
                        .refused_sends
                        .iter()
                        .any(|send| send.effect_id == intent.effect_id)
                })
            {
                return;
            }
            let action = decide_reconcile(intent, &probed, now, backoff);
            // A replacement admission can establish that the entire pool's
            // reset exceeds the budget. End the worker now, not on a later poll.
            if intent.effect_id.starts_with("account-reprobe-") {
                if let prefrontal_core::effects::ReconcileProbe::Resolved(
                    IntentOutcome::Terminal {
                        error_code,
                        error_json,
                    },
                ) = &probed
                {
                    let _ = self.store.resolve_reconciled_intent(
                        &intent.effect_id,
                        &IntentOutcome::Terminal {
                            error_code: error_code.clone(),
                            error_json: error_json.clone(),
                        },
                        now,
                    );
                    if let Some(session) = intent.target_session.as_deref() {
                        let message = error_json
                            .as_deref()
                            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                            .and_then(|value| value["message"].as_str().map(str::to_owned));
                        self.work
                            .terminalize_session(
                                self.work_context().ports,
                                session,
                                TaskTransitionEvent::SessionError,
                                crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED,
                                message,
                            )
                            .await;
                    }
                    return;
                }
            }
            // The executor may have received another allocator refusal. Its atomic
            // deferral owns the wake; ordinary reconcile backoff must not erase it.
            if matches!(probed, prefrontal_core::effects::ReconcileProbe::Unresolved)
                && self
                    .store
                    .get_intent(&intent.effect_id)
                    .ok()
                    .flatten()
                    .and_then(|i| {
                        crate::routing_wait::RoutingWait::from_error_json(i.error_json.as_deref())
                    })
                    .is_some_and(|wait| wait.retry_at > now)
            {
                return;
            }
            // Once delivery was attempted, only a fresh allocator refusal can
            // establish another account hold. A lost reply is truly unknown.
            match apply_action(self.store.as_ref(), intent, action, now) {
                Ok(ReconcileStep::Resolved)
                | Ok(ReconcileStep::Rescheduled)
                | Ok(ReconcileStep::WaitingOnRun) => {}
                _ => {
                    let _ = self.store.bump_reconcile(
                        &intent.effect_id,
                        now + backoff.delay_ms(intent.reconcile_attempts),
                    );
                }
            }
            if let Some(task) = intent
                .task_id
                .as_deref()
                .and_then(|id| self.store.get_task(id).ok().flatten())
            {
                self.work
                    .stop_declined_worker_send(self.work_context().ports, &task)
                    .await;
            }
            self.continue_cancel_worktree_cleanup_after_abort(intent);
        })
    }
}
