//! Admission and account recovery for spec legs that inherit an aggregator route.

use super::*;
use crate::consult::runtime::{
    synthesizer_pin_is_callers, temporary_chair_refusal, AdmittedSynthesizerPin,
    EffectiveSynthesizerConfig, PINNED_ROUTE_ACCOUNT_REFUSED, PINNED_ROUTE_CREDIT_REFUSED,
};
use prefrontal_base::routing_cooldown::DecisionSurface;
use prefrontal_core::campaign::SpecRefireParkAsk;

pub(super) const AGGREGATOR_CREDIT_PARK_SCOPE: &str = "spec aggregator admission";

#[derive(Clone, Copy)]
pub(super) enum InheritedAggregatorLeg {
    RulingApplication,
    MintOnlyGeneration,
    SlicePlanReask,
}

impl InheritedAggregatorLeg {
    fn completion(self) -> CompletionKind {
        match self {
            Self::RulingApplication => CompletionKind::SubmitTool,
            Self::MintOnlyGeneration | Self::SlicePlanReask => CompletionKind::FinalText,
        }
    }

    pub(super) fn park(self) -> SpecRefireParkAsk {
        match self {
            Self::RulingApplication => SpecRefireParkAsk::RulingApplication,
            Self::MintOnlyGeneration | Self::SlicePlanReask => SpecRefireParkAsk::AggregatorCredit,
        }
    }

    pub(super) fn is_parked(
        self,
        ports: &dyn CampaignPorts,
        id: &str,
    ) -> Result<bool, ManagerOpError> {
        AskStore::get(ports.store().as_ref(), &self.park().request_id(id))
            .map(|ask| ask.is_some())
            .map_err(|error| ManagerOpError::store(error.to_string()))
    }

    pub(super) fn credit_park_question(self, id: &str, reason: &str) -> String {
        let leg = match self {
            Self::RulingApplication => "the ruling pass",
            Self::MintOnlyGeneration => "slice generation",
            Self::SlicePlanReask => "the slice-plan re-ask",
        };
        format!("Campaign {id} is parked before {leg}: {reason} When a login for the model has credit again, answer \"refire\" with work(action=\"prompt\", id=\"{id}\", prompt=\"refire\"). Any other answer keeps it parked.")
    }
}

pub(super) fn aggregator_credit_park_options() -> Vec<AskOption> {
    vec![
        AskOption {
            label: "refire".to_string(),
            description: None,
            tradeoff: None,
            recommended: Some(true),
        },
        AskOption {
            label: "keep parked".to_string(),
            description: None,
            tradeoff: None,
            recommended: None,
        },
    ]
}

pub(super) struct AdmittedSpecAggregator {
    pub(super) route_key: String,
    pub(super) prompt_params: Value,
    capacity_key: Option<String>,
    decision_id: String,
    decision_surface: DecisionSurface,
    credit_context: Value,
}

impl AdmittedSpecAggregator {
    pub(super) fn from_chair(chair: AdmittedSynthesizerPin) -> Self {
        let (route_key, prompt_params) = synthesizer_pinned_route(Some(&chair), "", &Value::Null);
        let mut credit_context = json!({});
        chair.record_chair_reselection(&mut credit_context);
        Self {
            route_key,
            prompt_params,
            capacity_key: Some(chair.capacity_key),
            decision_id: chair.decision_id,
            decision_surface: chair.decision_surface,
            credit_context,
        }
    }

    pub(super) fn route_context(&self, context: Option<String>) -> Option<String> {
        let mut context = context
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        if let (Some(context), Some(credit)) =
            (context.as_object_mut(), self.credit_context.as_object())
        {
            context.extend(credit.clone());
        }
        route_metadata_json(
            Some(context.to_string()),
            &self.route_key,
            self.capacity_key.as_deref(),
            Some(&self.decision_id),
            self.decision_surface,
            self.prompt_params["project_id"].as_str(),
        )
    }
}

impl CampaignService {
    /// Returns no route when the campaign is waiting for its owner to refire
    /// after fixing the account refusal.
    pub(super) async fn admit_spec_aggregator_leg(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        route: &str,
        variant: Option<&str>,
        leg: InheritedAggregatorLeg,
    ) -> Result<Option<AdmittedSpecAggregator>, ManagerOpError> {
        let consult = &snapshot.consult;
        let ask_id = leg.park().request_id(&consult.consult_id);
        let completion = leg.completion();
        let refusal = match self
            .admit_consult_route_pin(consult, route, variant, completion)
            .await
        {
            Ok(admitted) => {
                let capacity_key = admitted_capacity_key(&admitted, route);
                let mut prompt_params = admitted.prompt_params;
                if !prompt_params.is_object() {
                    prompt_params = json!({});
                }
                if let Some(variant) = variant {
                    prompt_params["variant"] = json!(variant);
                }
                return Ok(Some(AdmittedSpecAggregator {
                    route_key: route.to_string(),
                    prompt_params,
                    capacity_key,
                    decision_id: admitted.decision_id,
                    decision_surface: admitted.decision_surface,
                    credit_context: json!({}),
                }));
            }
            Err(error) if temporary_chair_refusal(&error) => {
                let round_zero = self.consult_round_zero(ports, &consult.consult_id)?;
                if synthesizer_pin_is_callers(consult, round_zero.as_ref()) {
                    return Err(error);
                }
                let previous = EffectiveSynthesizerConfig {
                    model: route.to_owned(),
                    variant: variant.map(str::to_owned),
                };
                let chair = self
                    .reselect_review_chair(consult, completion, &previous, &error)
                    .await?;
                return Ok(Some(AdmittedSpecAggregator::from_chair(chair)));
            }
            Err(error)
                if matches!(
                    error.code,
                    PINNED_ROUTE_ACCOUNT_REFUSED | PINNED_ROUTE_CREDIT_REFUSED
                ) =>
            {
                error
            }
            Err(error) => return Err(error),
        };

        let round_zero = self.consult_round_zero(ports, &consult.consult_id)?;
        let reason = if synthesizer_pin_is_callers(consult, round_zero.as_ref()) {
            format!(
                "The caller pinned this login, so no other login was tried. {}",
                refusal.message
            )
        } else {
            let replacement = if refusal.code == PINNED_ROUTE_CREDIT_REFUSED {
                self.admit_chair_after_credit_refusal(consult, route, variant, completion)
                    .await
            } else {
                self.reselect_synthesizer_same_model_excluding(consult, route, completion, &[])
                    .await
            };
            match replacement {
                Ok(Some(chair)) => return Ok(Some(AdmittedSpecAggregator::from_chair(chair))),
                Ok(None) => {}
                Err(error) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] {} could not reselect an aggregator after a pinned account refusal: {}",
                    consult.consult_id, error.message
                ),
            }
            format!("No other login can serve this model. {}", refusal.message)
        };
        match leg {
            InheritedAggregatorLeg::RulingApplication => {
                let folder = self.report_folder(ports, &snapshot.consult).await;
                self.park_spec_ruling_application_credit(ports, snapshot, &folder.path, &reason)?
            }
            InheritedAggregatorLeg::MintOnlyGeneration | InheritedAggregatorLeg::SlicePlanReask => {
                self.park_spec_aggregator_credit(ports, snapshot, ask_id, leg, &reason)?;
            }
        }
        Ok(None)
    }

    fn park_spec_aggregator_credit(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        ask_id: String,
        leg: InheritedAggregatorLeg,
        reason: &str,
    ) -> Result<(), ManagerOpError> {
        let id = &snapshot.consult.consult_id;
        AskStore::record(
            ports.store().as_ref(),
            &RecordAskInput {
                request_id: Some(ask_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: id.clone(),
                task_id: Some(id.clone()),
                parent_session_id: snapshot.consult.caller_session.clone(),
                owner_instance_id: Some("broca".to_string()),
                question: leg.credit_park_question(id, reason),
                context: Some(reason.to_string()),
                why_it_matters: None,
                reversibility: Some(0.9),
                scope: Some(AGGREGATOR_CREDIT_PARK_SCOPE.to_string()),
                material_damage: Some(false),
                refs: Some(vec![format!("campaign:{id}")]),
                default_decision: Some("keep parked".to_string()),
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.0,
                }),
                options: Some(aggregator_credit_park_options()),
                answer_kind: Some(AskAnswerKind::Single),
                urgency: Some(AskUrgency::High),
                blocking: Some(true),
                asked_at: Some(now_ms()),
            },
        )
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(())
    }
}
