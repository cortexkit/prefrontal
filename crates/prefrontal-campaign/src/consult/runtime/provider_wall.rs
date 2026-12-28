use super::*;

pub(super) const SCOPE: &str = "spec provider retry_after wall";
pub(super) const SWITCH_PIN: &str = "switch the synthesizer pin";
pub(super) const CONTINUE_WITHOUT_SEAT: &str = "continue with the seats available";
const APPLIED_ASK: &str = "providerWallAppliedAsk";

pub(super) fn is_provider_wall_ask(ask: &AskRequest, consult_id: &str) -> bool {
    ask.scope.as_deref() == Some(SCOPE)
        && ask.asker_session_id == consult_id
        && ask.task_id.as_deref() == Some(consult_id)
        && ask.request_id.starts_with("owner-loop-wall-")
}

fn wall_ask_id(attempt: &LlmAttemptRecord) -> Option<String> {
    match (attempt.phase, attempt.state) {
        (ConsultPhase::Fanout | ConsultPhase::Merge, LlmAttemptState::Sent) => {
            Some(format!("owner-loop-wall-{}", attempt.attempt_id))
        }
        (ConsultPhase::Fanout | ConsultPhase::Merge, LlmAttemptState::Prepared) => {
            // A same-strike retry inherits the wall on the immediately preceding attempt.
            let (base, n) = replacement_attempt_identity(&attempt.attempt_id);
            let ask_id = match n {
                0 => return None,
                1 => format!("owner-loop-wall-{base}"),
                _ => format!("owner-loop-wall-{base}-grace-replacement-{}", n - 1),
            };
            let applied = attempt
                .registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .is_some_and(|context| context[APPLIED_ASK] == ask_id);
            (!applied).then_some(ask_id)
        }
        _ => None,
    }
}

fn wall_ask(
    ports: &dyn CampaignPorts,
    attempt: &LlmAttemptRecord,
) -> Result<Option<AskRequest>, ManagerOpError> {
    let Some(ask_id) = wall_ask_id(attempt) else {
        return Ok(None);
    };
    AskStore::get(ports.store().as_ref(), &ask_id)
        .map(|ask| ask.filter(|ask| is_provider_wall_ask(ask, &attempt.consult_id)))
        .map_err(|error| ManagerOpError::store(error.to_string()))
}

fn switches_pin(attempt: &LlmAttemptRecord, ask: &AskRequest) -> bool {
    attempt.phase == ConsultPhase::Merge
        && crate::spec::runtime::spec_recovery_recorded_option(ask) == Some(SWITCH_PIN)
}

fn releases_seat(attempt: &LlmAttemptRecord, ask: &AskRequest) -> bool {
    attempt.phase == ConsultPhase::Fanout
        && crate::spec::panel_carry::answer_continues_without_seat(ask)
}

impl CampaignService {
    /// An owner answer can advance a wall before its scheduled wake-up.
    pub(super) async fn apply_spec_provider_wall_answers(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        now: i64,
    ) -> bool {
        for attempt in snapshot.attempts.iter().filter(|attempt| {
            LifecyclePhase::from(attempt.phase) == snapshot.consult.phase
                && attempt.phase_epoch == snapshot.consult.phase_epoch
                && attempt.round == snapshot.consult.round
                && attempt.next_action_at > now
        }) {
            let Ok(Some(ask)) = wall_ask(ports.as_ref(), attempt) else {
                continue;
            };
            if (switches_pin(attempt, &ask) || releases_seat(attempt, &ask))
                && self
                    .apply_spec_provider_wall_choice(
                        ports.as_ref(),
                        &snapshot.consult,
                        attempt,
                        &ask,
                        now,
                    )
                    .await
            {
                return true;
            }
        }
        false
    }

    /// The recovery driver also visits individual attempts. Check the wall
    /// before dispatch, including on a prepared retry from a failed merge run.
    pub(super) async fn drive_due_spec_provider_wall(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        let ask = match wall_ask(ports.as_ref(), attempt) {
            Ok(Some(ask)) => ask,
            Ok(None) => return false,
            Err(_) => return true,
        };
        let Ok(Some(consult)) = ports.store().get_consult(&attempt.consult_id) else {
            return true;
        };
        self.drive_spec_provider_wall(ports, &consult, attempt, &ask, now)
            .await
    }

    pub(super) async fn drive_spec_provider_wall(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult: &prefrontal_core::consult::ConsultRecord,
        attempt: &LlmAttemptRecord,
        ask: &AskRequest,
        now: i64,
    ) -> bool {
        let Some(until) = ask
            .silence_policy
            .as_ref()
            .and_then(|policy| policy.wait_until)
        else {
            return false;
        };
        // Close the unanswered ask before retrying, including when a failed run
        // already left a prepared retry. The wait is now served.
        let current = if now >= until
            && ask.answered_at.is_none()
            && ask.auto_proceeded_at.is_none()
            && ask.canceled_at.is_none()
        {
            let store = ports.store();
            match AskStore::mark_auto_proceeded(store.as_ref(), &ask.request_id, now).and_then(
                |proceeded| {
                    if proceeded {
                        Ok(None)
                    } else {
                        // An answer may have won the race with the default write.
                        AskStore::get(store.as_ref(), &ask.request_id)
                    }
                },
            ) {
                Ok(current) => current,
                Err(error) => {
                    tracing::warn!(ask_id = %ask.request_id, %error, "provider_wall_default_write_failed");
                    return true;
                }
            }
        } else {
            None
        };
        let ask = current.as_ref().unwrap_or(ask);
        if self
            .apply_spec_provider_wall_choice(ports.as_ref(), consult, attempt, ask, now)
            .await
        {
            return true;
        }
        if attempt.state == LlmAttemptState::Prepared {
            return now < until;
        }
        if attempt.state == LlmAttemptState::Sent && now < until {
            if attempt.next_action_at != until {
                attempt_write_applied(
                    &attempt.attempt_id,
                    "refresh_llm_attempt",
                    ports
                        .store()
                        .refresh_llm_attempt(&attempt.attempt_id, until, now),
                );
            }
            return true;
        }
        let error = json!({"code":"provider_retry_after_elapsed", "retry_until":until});
        if self
            .prepare_provider_wall_retry(
                ports.as_ref(),
                consult,
                attempt,
                &error,
                until.max(now),
                now,
            )
            .is_some()
        {
            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
        }
        true
    }

    fn prepare_provider_wall_retry(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        attempt: &LlmAttemptRecord,
        error: &Value,
        retry_at: i64,
        now: i64,
    ) -> Option<LlmAttemptRecord> {
        if attempt.state == LlmAttemptState::Sent
            && !attempt_write_applied(
                &attempt.attempt_id,
                "begin_canceling",
                ports.store().begin_canceling(attempt, now),
            )
        {
            return None;
        }
        self.create_same_strike_replacement(
            ports,
            consult,
            attempt,
            &error.to_string(),
            now,
            Some(retry_at),
        )
        .ok()
        .flatten()
    }

    async fn apply_spec_provider_wall_choice(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        attempt: &LlmAttemptRecord,
        ask: &AskRequest,
        now: i64,
    ) -> bool {
        if releases_seat(attempt, ask) {
            let error = json!({"code":crate::spec::panel_carry::RETIRED_BY_OWNER}).to_string();
            let settled = match attempt.state {
                LlmAttemptState::Sent => {
                    attempt_write_applied(
                        &attempt.attempt_id,
                        "begin_canceling",
                        ports.store().begin_canceling(attempt, now),
                    ) && attempt_write_applied(
                        &attempt.attempt_id,
                        "release provider-walled seat",
                        ports
                            .store()
                            .fail_canceling_after_grace(&attempt.attempt_id, &error, now),
                    )
                }
                LlmAttemptState::Prepared => attempt_write_applied(
                    &attempt.attempt_id,
                    "release provider-walled seat",
                    ports
                        .store()
                        .fail_llm_attempt_send(&attempt.attempt_id, &error, now),
                ),
                _ => false,
            };
            if settled {
                self.kick_consult(ports, attempt.consult_id.clone());
            }
            return settled;
        }
        if !switches_pin(attempt, ask) {
            return false;
        }
        match self
            .switch_provider_walled_synthesizer(ports, consult, attempt, ask, now)
            .await
        {
            Ok(switched) => switched,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not switch provider-walled synthesizer {}: {}", attempt.attempt_id, error.message);
                false
            }
        }
    }

    async fn switch_provider_walled_synthesizer(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        attempt: &LlmAttemptRecord,
        ask: &AskRequest,
        now: i64,
    ) -> Result<bool, ManagerOpError> {
        let Some((walled, _)) = consult_route_identity(attempt) else {
            return Ok(false);
        };
        let Some(until) = ask
            .silence_policy
            .as_ref()
            .and_then(|policy| policy.wait_until)
        else {
            return Ok(false);
        };
        let mut excluded = vec![walled.clone()];
        if let Some(model_key) = capacity_from_route_key(&walled).filter(|key| key != &walled) {
            excluded.push(model_key);
        }
        let selection = self
            .select_synthesizer_route(consult, CompletionKind::SubmitTool, &excluded)
            .await?;
        let route = &selection.selected.route_key;
        let same_model = seating::same_chair_model(
            capacity_from_route_key(route).as_deref().unwrap_or(route),
            capacity_from_route_key(&walled)
                .as_deref()
                .unwrap_or(&walled),
        );
        let result = if route == &walled || same_model || selection.selected.broca_runner().is_err()
        {
            Ok(false)
        } else {
            self.freeze_switched_synthesizer(ports, consult, attempt, ask, &selection, until, now)
                .await
        };
        if !matches!(result, Ok(true)) {
            let _ = self
                .ctx
                .route_cooldown_recorder
                .cancel_route_decision(&selection.decision_id)
                .await;
        }
        result
    }

    async fn freeze_switched_synthesizer(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        attempt: &LlmAttemptRecord,
        ask: &AskRequest,
        selection: &prefrontal_base::routing_cooldown::RouteSelectResult,
        until: i64,
        now: i64,
    ) -> Result<bool, ManagerOpError> {
        let prepared;
        let retry = if attempt.state == LlmAttemptState::Prepared {
            attempt
        } else {
            let error = json!({"code":"provider_wall_pin_switch", "retry_until":until});
            let Some(replacement) = self.prepare_provider_wall_retry(
                ports,
                consult,
                attempt,
                &error,
                until.max(now),
                now,
            ) else {
                return Ok(false);
            };
            prepared = replacement;
            &prepared
        };
        let raw = ports
            .store()
            .get_llm_attempt_payload(&retry.attempt_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("provider wall retry has no payload"))?;
        let mut payload: Value = serde_json::from_str(&raw)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let selected = &selection.selected;
        let params = &selected.prompt_params;
        let route = &selected.route_key;
        let (provider, model) = split_route_key(route)?;
        let variant = params["variant"].as_str();
        let object = payload.as_object_mut().ok_or_else(|| {
            ManagerOpError::corrupt("provider wall retry payload is not an object")
        })?;
        object.remove("auth");
        object.remove("service_tier");
        object.remove("route_decision_id");
        object.remove("account_route");
        if let Some(tier) = params["service_tier_chosen"]
            .as_str()
            .filter(|tier| matches!(*tier, "fast" | "ultrafast"))
        {
            object.insert("service_tier".into(), json!(tier));
        }
        payload["model"] = params.get("runner").cloned().unwrap_or_else(|| {
            json!(prefrontal_base::routing_wire::RunnerModel::broca(
                provider, model, variant
            ))
        });
        if let Some(variant) = variant {
            payload["model"]["variant"] = json!(variant);
        }
        if selection.decision_surface == prefrontal_base::routing_cooldown::DecisionSurface::V1 {
            prefrontal_base::llm_runner_consumer::attach_routing_send(
                &mut payload,
                &selection.decision_id,
                &provider,
                &model,
            );
        }
        let generation = consult_generation_config(params);
        payload["generation"] = generation;
        apply_route_dependent_payload_members(
            &mut payload,
            ConsultKind::Spec,
            retry.phase,
            &retry.subject_key,
            route,
        );

        let mut context = crate::consult::repository_session::context(retry);
        crate::consult::repository_session::forget_module_hooks(&mut context);
        crate::consult::repository_session::forget_session_scope(&mut context);
        if let Some(context) = context.as_object_mut() {
            for key in [
                "brocaSend",
                "decisionID",
                "routingWaitBudget",
                "workerPlacement",
            ] {
                context.remove(key);
            }
        }
        if let Some(placement) =
            prefrontal_core::manager::substrate::WorkerPlacement::from_model(&payload["model"])
        {
            context["workerPlacement"] = json!(placement);
        }
        context[APPLIED_ASK] = json!(ask.request_id);
        let context = route_metadata_json(
            Some(context.to_string()),
            route,
            Some(&selected.capacity_key),
            Some(&selection.decision_id),
            selection.decision_surface,
            params["project_id"].as_str(),
        )
        .expect("route metadata is an object");
        let switched = ports
            .store()
            .switch_parked_synthesizer(
                retry,
                &payload.to_string(),
                &context,
                &json!({"model":route, "variant":variant}),
                now,
            )
            .map_err(ManagerOpError::store)?;
        if switched {
            self.kick_consult(ports, retry.consult_id.clone());
        }
        Ok(switched)
    }
}
