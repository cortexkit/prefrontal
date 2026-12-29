use super::recovery::RouteReport;
use super::*;
use prefrontal_base::routing_wait::{is_routing_outage, RoutingWait};

const CREDIT_RESELECTED_CHAIR: &str = "creditReselectedChair";

/// How long a chair waits, counted from its refusal, for routing to take the
/// report of it. After that the seat keeps its refusal.
const CHAIR_REPORT_WAIT_MS: i64 = 15 * 60_000;

/// The seat waits until its refusal can be reported again. The drive's retry time
/// is already set, and the pass didn't fail.
pub(crate) const CHAIR_REFUSAL_UNREPORTED: &str = "chair_refusal_unreported";

pub(crate) fn synthesizer_route_input(
    consult: &ConsultRecord,
    completion: CompletionKind,
    pin: Option<Value>,
    exclude: &[String],
) -> Result<RouteSelectInput, ManagerOpError> {
    let routes = |raw: &str, what: &str| {
        serde_json::from_str::<Vec<String>>(raw)
            .map_err(|error| ManagerOpError::corrupt(format!("consult {what}: {error}")))
    };
    let mut exclude_route_keys = routes(&consult.exclude_route_keys_json, "excluded route keys")?;
    exclude_route_keys.extend_from_slice(exclude);
    Ok(RouteSelectInput {
        cost: super::spend_recovery::cost(consult, now_ms()),
        project_root: Some(consult.caller_directory.clone()),
        tier_consumer: Some("synthesizer".into()),
        service_tier: None,
        target_agent: "oracle".into(),
        consumer: Some(prefrontal_core::module_name!(".athena.synthesizer").into()),
        executor: Some(WorkerSubstrate::Broca),
        workload: Some("athena".into()),
        completion: Some(completion),
        pin,
        pin_origin: None,
        pin_fallback: None,
        requirements: json!({"iq": 90, "eq": 0}),
        available_models: routes(&consult.available_models_json, "available models")?,
        substrate: Some(WorkerSubstrate::Broca),
        exclude_route_keys,
        required_capabilities: None,
        subscription_keys: routes(&consult.subscription_keys_json, "subscription keys")?,
        prefer_prompt_cache: false,
        task_id: Some(consult.consult_id.clone()),
        task_ref: Some(consult.consult_id.clone()),
        parent_session_id: consult.caller_session.clone(),
        send_id: None,
        concurrency_slots: None,
    })
}

pub(crate) fn billing_exhausted_error(error: &Value) -> bool {
    error["provider_code"] == "billing_exhausted" || error["code"] == "billing_exhausted"
}

/// A terminal run stores the runner error under `provider`; some send errors are direct.
pub(crate) fn attempt_billing_exhausted(attempt: &LlmAttemptRecord) -> bool {
    matches!(
        attempt.state,
        LlmAttemptState::Failed | LlmAttemptState::Dead
    ) && attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|error| {
            billing_exhausted_error(&error["provider"]) || billing_exhausted_error(&error)
        })
}

impl CampaignService {
    pub(crate) async fn admit_chair_after_credit_refusal(
        &self,
        consult: &ConsultRecord,
        spent_route: &str,
        variant: Option<&str>,
        completion: CompletionKind,
    ) -> Result<Option<AdmittedSynthesizerPin>, ManagerOpError> {
        let Some((_, model)) = spent_route.split_once('/') else {
            return Ok(None);
        };
        let mut pin = json!({"model": model});
        if let Some(variant) = variant {
            pin["variant"] = json!(variant);
        }
        let input =
            synthesizer_route_input(consult, completion, Some(pin), &[spent_route.to_owned()])?;
        let selection = match self.ctx.route_cooldown_recorder.select_route(input).await {
            Ok(selection) => selection,
            Err(error)
                if RoutingWait::select(&error, 0, i64::MAX).is_some()
                    || is_routing_outage(&error) =>
            {
                return Err(ManagerOpError::executor(error));
            }
            Err(_) => return Ok(None),
        };
        let mut selected = selection.selected;
        let chosen_variant = selected.prompt_params["variant"].as_str();
        if !same_chair_model(spent_route, &selected.route_key)
            || spent_route == selected.route_key
            || variant
                .zip(chosen_variant)
                .is_some_and(|(requested, chosen)| requested != chosen)
            || selected.broca_runner().is_err()
        {
            self.ctx
                .route_cooldown_recorder
                .cancel_route_decision(&selection.decision_id)
                .await
                .map_err(ManagerOpError::executor)?;
            return Ok(None);
        }
        // A provider can return a default variant even for a request with none.
        // Keep the frozen variant, including its absence, in the new send.
        if variant.is_none() {
            if let Some(params) = selected.prompt_params.as_object_mut() {
                params.remove("variant");
                if let Some(runner) = params.get_mut("runner").and_then(Value::as_object_mut) {
                    runner.remove("variant");
                }
            }
        }
        Ok(Some(AdmittedSynthesizerPin {
            pin: EffectiveSynthesizerConfig {
                model: selected.route_key,
                variant: variant.map(str::to_owned),
            },
            prompt_params: selected.prompt_params,
            capacity_key: selected.capacity_key,
            decision_id: selection.decision_id,
            decision_surface: selection.decision_surface,
            credit_reselected_from: Some(spent_route.to_owned()),
            review_reselected_from: None,
        }))
    }

    pub(crate) async fn retry_chair_after_billing(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        seat_attempts: &[&LlmAttemptRecord],
        refused: &LlmAttemptRecord,
        completion: CompletionKind,
    ) -> Result<Option<AdmittedSynthesizerPin>, ManagerOpError> {
        if !attempt_billing_exhausted(refused)
            || seat_attempts.iter().any(|earlier| {
                earlier.attempt_n < refused.attempt_n && attempt_billing_exhausted(earlier)
            })
        {
            return Ok(None);
        }
        let round_zero = self.consult_round_zero(ports, &consult.consult_id)?;
        if synthesizer_pin_is_callers(consult, round_zero.as_ref()) {
            return Ok(None);
        }
        let Some(route) = frozen_attempt_route_key(refused) else {
            return Ok(None);
        };
        let variant = frozen_chair_variant(ports, refused)?;
        // The select below leaves out the refused route, so it doesn't depend on
        // routing having taken the report.
        self.report_chair_refusal(ports, refused).await?;
        self.admit_chair_after_credit_refusal(consult, &route, variant.as_deref(), completion)
            .await
    }

    /// Report why this chair's account refused it. Other attempts' reports are left
    /// to the recovery pass, so none of them can hold up this seat.
    pub(crate) async fn report_chair_refusal(
        &self,
        ports: &dyn CampaignPorts,
        refused: &LlmAttemptRecord,
    ) -> Result<RouteReport, ManagerOpError> {
        let Some(row) = ports
            .store()
            .unreported_route_outcome(&refused.attempt_id)
            .map_err(ManagerOpError::store)?
        else {
            let had_decision = prefrontal_base::routing_report::attempt_decision(refused).is_some();
            return Ok(if had_decision {
                RouteReport::Accepted
            } else {
                RouteReport::Dropped
            });
        };
        let now = ports.recovery_clock().now_ms();
        if let Some(at) = self.consult.route_report_held_until(&row.attempt_id, now) {
            return Ok(RouteReport::RetryAt(at));
        }
        Ok(self.report_consult_route_outcome(ports, &row, now).await)
    }

    /// Ask routing for the same model on another account after a refusal that isn't
    /// about credit. Routing that knows of the refusal may answer with another
    /// account on the same route. Otherwise it could answer with the refused one, so
    /// the route is left out, and if no other route serves the model, the seat waits
    /// until its report is due again.
    pub(super) async fn reselect_chair_once_reported(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        refused: &LlmAttemptRecord,
        route: &str,
    ) -> Result<Option<AdmittedSynthesizerPin>, ManagerOpError> {
        let report = self.report_chair_refusal(ports, refused).await?;
        // A runner that reports its own account refusals has told routing already.
        let known = report == RouteReport::Accepted
            || (report == RouteReport::Enqueued && self.consult_reports_admissions(ports, refused));
        if known {
            return self
                .reselect_synthesizer_same_model(consult, route, &[])
                .await;
        }
        let other = self
            .reselect_synthesizer_same_model(consult, route, &[route.to_owned()])
            .await?;
        let RouteReport::RetryAt(at) = report else {
            return Ok(other);
        };
        let give_up_at = refused
            .settled_at
            .unwrap_or(refused.created_at)
            .saturating_add(CHAIR_REPORT_WAIT_MS);
        if other.is_some() || ports.recovery_clock().now_ms() >= give_up_at {
            return Ok(other);
        }
        self.consult
            .defer_drive_retry(&consult.consult_id, consult.phase_epoch, at);
        Err(ManagerOpError {
            code: CHAIR_REFUSAL_UNREPORTED,
            message: format!(
                "routing hasn't taken the report of the account refusal of attempt {}",
                refused.attempt_id
            ),
        })
    }
}

pub(crate) fn frozen_chair_variant(
    ports: &dyn CampaignPorts,
    attempt: &LlmAttemptRecord,
) -> Result<Option<String>, ManagerOpError> {
    Ok(ports
        .store()
        .get_llm_attempt_payload(&attempt.attempt_id)
        .map_err(ManagerOpError::store)?
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|payload| payload["model"]["variant"].as_str().map(str::to_owned)))
}

impl AdmittedSynthesizerPin {
    pub(crate) fn record_chair_reselection(&self, context: &mut Value) {
        if let Some(from) = &self.credit_reselected_from {
            context[CREDIT_RESELECTED_CHAIR] = json!({"pin": self.pin, "fromRoute": from});
        }
        if let Some((from, reason)) = &self.review_reselected_from {
            context["reviewReselectedChair"] =
                json!({"pin": self.pin, "fromRoute": from, "reason": reason});
        }
    }
}

/// Recover a replacement from the attempt that actually used it. The original
/// panel selection remains historical, and an owner's later override wins.
pub(crate) fn recovered_chair_pin(
    snapshot: &ConsultSnapshot,
) -> Option<EffectiveSynthesizerConfig> {
    let owner_pin = seating::provider_wall_synthesizer_pin(&snapshot.consult);
    let mut recovered: Option<EffectiveSynthesizerConfig> = None;
    for attempt in &snapshot.attempts {
        let context = crate::consult::repository_session::context(attempt);
        if owner_pin.is_none()
            && matches!(
                attempt.phase,
                ConsultPhase::Merge | ConsultPhase::Synthesize
            )
            && context[super::spend_recovery::RESTRICTED_SEAT] == true
            && matches!(
                attempt.state,
                LlmAttemptState::Sent | LlmAttemptState::Replied
            )
        {
            if let Some(model) = context["routeKey"].as_str() {
                recovered = Some(EffectiveSynthesizerConfig {
                    model: model.to_owned(),
                    variant: context["spendVariant"].as_str().map(str::to_owned),
                });
            }
            continue;
        }
        if owner_pin.is_none() && context["reviewReselectedChair"].is_object() {
            // The new route was frozen with this attempt, superseding any
            // earlier credit-based override.
            recovered = None;
        }
        let change = &context[CREDIT_RESELECTED_CHAIR];
        let Ok(pin) = serde_json::from_value::<EffectiveSynthesizerConfig>(change["pin"].clone())
        else {
            continue;
        };
        if context["routeKey"].as_str() == Some(&pin.model)
            && owner_pin.as_ref().is_none_or(|owner| {
                change["fromRoute"].as_str()
                    == Some(recovered.as_ref().unwrap_or(owner).model.as_str())
            })
        {
            recovered = Some(pin);
        }
    }
    recovered
}
