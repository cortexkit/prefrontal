use prefrontal_base::op_error::ManagerOpError;
use prefrontal_core::consult::ConsultRecord;

use super::super::drive::mark_fresh_selection_error;
use super::{AdmittedSynthesizerPin, CampaignService, CompletionKind, EffectiveSynthesizerConfig};
use prefrontal_base::routing_wait::{
    cause_ends_by_itself, pinned_route_rejection_cause, RoutingWait,
};

pub(crate) fn temporary_chair_refusal(error: &ManagerOpError) -> bool {
    pinned_route_rejection_cause(&error.message).is_some_and(cause_ends_by_itself)
        || RoutingWait::pinned_route_after(error.code, &error.message, 0, 0)
            .is_some_and(|wait| wait.provider_resets_at_ms.is_some())
        || (!prefrontal_base::routing_wait::is_routing_outage(&error.message)
            && super::panel_wait::selection_wait_error(&error.message))
}

impl CampaignService {
    pub(crate) async fn reselect_review_chair(
        &self,
        consult: &ConsultRecord,
        completion: CompletionKind,
        previous: &EffectiveSynthesizerConfig,
        refusal: &ManagerOpError,
    ) -> Result<AdmittedSynthesizerPin, ManagerOpError> {
        let selection = self
            .select_synthesizer_route(consult, completion, &[])
            .await?;
        let selected = selection.selected;
        if let Err(error) = selected.broca_runner() {
            self.ctx
                .route_cooldown_recorder
                .cancel_route_decision(&selection.decision_id)
                .await
                .map_err(ManagerOpError::executor)?;
            return Err(ManagerOpError::executor(error));
        }
        let variant = selected.prompt_params["variant"]
            .as_str()
            .map(str::to_owned);
        let pin = EffectiveSynthesizerConfig {
            model: selected.route_key,
            variant,
        };
        let review_reselected_from =
            (pin.model != previous.model || pin.variant != previous.variant).then(|| {
                (
                    previous.model.clone(),
                    pinned_route_rejection_cause(&refusal.message)
                        .unwrap_or(refusal.code)
                        .to_owned(),
                )
            });
        Ok(AdmittedSynthesizerPin {
            pin,
            prompt_params: selected.prompt_params,
            capacity_key: selected.capacity_key,
            decision_id: selection.decision_id,
            decision_surface: selection.decision_surface,
            credit_reselected_from: None,
            review_reselected_from,
        })
    }

    /// Select the chair independently of the panel. Routing owns the consumer's
    /// settings pin; core freezes the answer, not the current settings.
    pub(super) async fn select_consult_synthesizer(
        &self,
        consult: &ConsultRecord,
        fresh: bool,
    ) -> Result<(EffectiveSynthesizerConfig, bool), ManagerOpError> {
        let selection = self
            .select_synthesizer_route(consult, CompletionKind::FinalText, &[])
            .await
            .map_err(|error| {
                if fresh {
                    mark_fresh_selection_error(error)
                } else {
                    error
                }
            })?;
        // Seating only freezes a route. The aggregator obtains its own fresh
        // pin admission when it dispatches, so this decision has no run to report.
        self.ctx
            .route_cooldown_recorder
            .cancel_route_decision(&selection.decision_id)
            .await
            .map_err(ManagerOpError::executor)?;
        selection
            .selected
            .broca_runner()
            .map_err(ManagerOpError::executor)?;
        let pinned = selection.selected.prompt_params["pin_outcome"].is_string();
        Ok((
            EffectiveSynthesizerConfig {
                model: selection.selected.route_key,
                variant: selection.selected.prompt_params["variant"]
                    .as_str()
                    .map(str::to_owned),
            },
            pinned,
        ))
    }
}
