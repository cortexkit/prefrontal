use super::*;
use prefrontal_base::routing_wait::{is_routing_outage, RoutingWait};

const CREDIT_RESELECTED_CHAIR: &str = "creditReselectedChair";

pub(super) fn synthesizer_route_input(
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
        self.report_consult_route_outcomes(ports, now_ms()).await;
        self.admit_chair_after_credit_refusal(consult, &route, variant.as_deref(), completion)
            .await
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
