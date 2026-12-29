//! Consult seating.

use super::chair_credit::synthesizer_route_input;
use super::*;
use crate::consult::evidence_images::has_pictures_to_show;
use crate::gather_evidence::runtime::SeatEvidenceDrift;
use crate::spec::runtime::SpecMemberRoundInputs;
use prefrontal_base::routing_cooldown::{terminal_select_request_refusal, PANEL_REPLACEMENT};
use prefrontal_base::routing_wait::{
    concurrency_full_error_reset, is_routing_outage, outage_since, RoutingWait, CONCURRENCY_FULL,
    ROUTING_OUTAGE,
};

#[path = "seating/panel_wait.rs"]
pub(super) mod panel_wait;
mod seat_replacement;
mod selection_readiness;
mod shared_evidence;
use panel_wait::replacement_capacity_error;
pub(crate) use panel_wait::{
    account_seat_budget_spent, finish_reseat, panel_model_wait_error, selection_wait_error,
};
pub(crate) use seat_replacement::{seat_needs_another_model, SeatReplacement};
#[cfg(feature = "test-support")]
mod visit_tests;
mod writer_selection;
pub(crate) use writer_selection::temporary_chair_refusal;

fn refresh_frozen_consult_body(
    ports: &dyn CampaignPorts,
    attempt: &mut LlmAttemptRecord,
    current: LlmAttemptRecord,
) -> Result<(), ManagerOpError> {
    if attempt.send_payload_json.is_empty() || attempt.payload_digest != current.payload_digest {
        // A competing admission may have refreshed runner credentials in the stored payload.
        attempt.send_payload_json = ports
            .store()
            .get_llm_attempt_payload(&attempt.attempt_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("attempt disappeared before pinned send"))?;
    }
    attempt.payload_digest = current.payload_digest;
    attempt.registry_context_json = current.registry_context_json;
    Ok(())
}

pub(crate) const PINNED_SYNTHESIZER_REFUSED: &str = "pinned_synthesizer_refused";

/// The code a chair's pin admission returns, inside this module only, when routing
/// refused the chair because its account can't pay (no credit, no entitlement).
/// [`CampaignService::admitted_synthesizer_pin`] turns it into either a re-selected
/// chair of the same model or [`PINNED_SYNTHESIZER_REFUSED`].
const SYNTHESIZER_ACCOUNT_REFUSED: &str = "synthesizer_account_refused";

/// A stored route whose login was refused without a time when it can be tried again.
pub(crate) const PINNED_ROUTE_ACCOUNT_REFUSED: &str = "pinned_route_account_refused";
pub(crate) const PINNED_ROUTE_CREDIT_REFUSED: &str = "pinned_route_credit_refused";

#[derive(Clone, Copy, PartialEq, Eq)]
enum PinAdmissionRole {
    Synthesizer,
    ReviewSeat,
    SpendWait,
    Other,
}

fn permanent_pin_refusal(cause: &str) -> bool {
    use cortexkit_role_routing::errors::PinUnavailableReason;

    // An absent reset is not enough: quota can be transient without a known
    // reset, and an unknown reason has no established retry policy.
    account_pin_refusal(cause)
        || matches!(
            PinUnavailableReason::parse(cause),
            PinUnavailableReason::Invalid
                | PinUnavailableReason::UnknownSlot
                | PinUnavailableReason::UnknownProvider
                | PinUnavailableReason::UnknownModel
                | PinUnavailableReason::InvalidVariant
                | PinUnavailableReason::Excluded
                | PinUnavailableReason::NotAvailable
        )
}

/// Whether routing refused a pin because of the account behind it rather than
/// the model. Another login may still serve the same model.
fn account_pin_refusal(cause: &str) -> bool {
    use cortexkit_role_routing::errors::PinUnavailableReason;

    review_reseat::account_login_refusal(cause)
        || matches!(
            PinUnavailableReason::parse(cause),
            PinUnavailableReason::CredentialUnentitled
                | PinUnavailableReason::CredentialBillingExhausted
        )
}

fn synthesizer_pin_refused(consult: &ConsultRecord, route: &str, cause: &str) -> ManagerOpError {
    // The user pinned this model, so nothing substitutes another one. The
    // message says what happened instead, for the caller who reads it.
    let message = if consult.kind == ConsultKind::Spec {
        format!(
            "The spec campaign stopped: its pinned spec-aggregator model {route} can't be used ({cause}), \
             and no other model replaces a pinned one. This round's merge was not published. \
             Fix the account or change the pin, then refire the campaign."
        )
    } else {
        format!(
            "The pinned aggregator model {route} can't be used ({cause}), and no other model \
             replaces a pinned one. This verdict is the panel's finished answers combined \
             without an aggregator's summary."
        )
    };
    ManagerOpError {
        code: PINNED_SYNTHESIZER_REFUSED,
        message,
    }
}

/// Share prompt inputs for one fanout visit. Load them only when a seat needs a
/// prompt, and start fresh on the next visit to see any new owner decisions.
pub(crate) struct SeatPreparation<'a> {
    pub(crate) snapshot: &'a ConsultSnapshot,
    pub(crate) panel_rounds: &'a [PanelRoundRecord],
    /// Members seated in this visit by asking routing for a replacement. The
    /// snapshot is older than their attempts.
    pub(crate) replacements: Vec<PanelMember>,
    prompt_inputs: Option<SeatPromptInputs>,
}

struct SeatPromptInputs {
    evidence: Vec<EvidenceUnit>,
    has_pictures: bool,
    evidence_text: shared_evidence::SharedEvidence,
    evidence_drift: SeatEvidenceDrift,
    previous_watermark: usize,
    last_round: i64,
    campaign: Option<CampaignRecord>,
    spec_round_inputs: Option<SpecMemberRoundInputs>,
}

impl<'a> SeatPreparation<'a> {
    pub(crate) fn new(snapshot: &'a ConsultSnapshot, panel_rounds: &'a [PanelRoundRecord]) -> Self {
        Self {
            snapshot,
            panel_rounds,
            replacements: Vec::new(),
            prompt_inputs: None,
        }
    }

    /// The record of `member`'s panel, with the replacements this visit made.
    pub(crate) fn panel_record(
        &self,
        member: &PanelMember,
        members: &[Option<PanelMember>],
    ) -> Option<Value> {
        crate::consult::panel_record::current(
            self.snapshot
                .panel_round
                .as_ref()
                .and_then(|round| round.selection_meta_json.as_deref()),
            member,
            members,
            &self.snapshot.attempts,
            &self.replacements,
        )
    }

    pub(crate) fn panel_record_for_attempt(
        &self,
        attempt: &LlmAttemptRecord,
        original: &PanelMember,
        members: &[Option<PanelMember>],
    ) -> Option<Value> {
        let current = attempt
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|mut context| {
                serde_json::from_value::<PanelMember>(context["member"].take()).ok()
            });
        self.panel_record(
            current
                .as_ref()
                .filter(|member| {
                    member.prompt_params[super::spend_recovery::RESTRICTED_SEAT] == true
                })
                .unwrap_or(original),
            members,
        )
    }

    fn prompt_inputs(
        &mut self,
        ports: &dyn CampaignPorts,
        panel_round: &PanelRoundRecord,
    ) -> Result<&mut SeatPromptInputs, ManagerOpError> {
        Ok(match &mut self.prompt_inputs {
            Some(view) => view,
            empty => {
                let consult = &self.snapshot.consult;
                let evidence = ports
                    .store()
                    .list_consult_evidence(
                        &consult.consult_id,
                        Some(panel_round.evidence_watermark),
                    )
                    .map_err(ManagerOpError::store)?
                    .iter()
                    .map(evidence_record_to_unit)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(ManagerOpError::corrupt)?;
                let has_pictures = has_pictures_to_show(
                    ports.store().as_ref(),
                    consult,
                    panel_round.evidence_watermark,
                )?;
                let previous_watermark = self
                    .panel_rounds
                    .iter()
                    .filter(|round| round.round < consult.round)
                    .map(|round| round.evidence_watermark)
                    .max()
                    .unwrap_or(0) as usize;
                let last_round = self
                    .panel_rounds
                    .iter()
                    .map(|round| round.round)
                    .max()
                    .unwrap_or(consult.round)
                    .max(consult.round);
                let campaign = (consult.kind == ConsultKind::Spec)
                    .then(|| ports.store().get_campaign(&consult.consult_id))
                    .transpose()?
                    .flatten();
                empty.insert(SeatPromptInputs {
                    evidence,
                    has_pictures,
                    evidence_text: Default::default(),
                    evidence_drift: SeatEvidenceDrift::default(),
                    previous_watermark,
                    last_round,
                    campaign,
                    spec_round_inputs: None,
                })
            }
        })
    }
}

impl CampaignService {
    /// The synthesizer pin a consult's aggregator runs on for this dispatch, or
    /// `None` for a legacy seating's slot-0 inheritance. The pin comes from
    /// [`consult_synthesizer_pin`]; routing then admits it the way it admits any
    /// pin: it must be served by Broca, outside the consult's caller
    /// exclusions, and not cooled, quota-blocked or held for the weekly head
    /// reserve. Operator exclude groups and explicit-only providers do not
    /// apply to a pin. `pin_fallback: "none"` keeps routing from choosing a
    /// different model. A rejected pin fails admission rather than silently
    /// replacing operator policy with the inherited slot-0 route.
    pub async fn admitted_synthesizer_pin(
        &self,
        consult: &prefrontal_core::consult::ConsultRecord,
        round_zero: Option<&PanelRoundRecord>,
    ) -> Result<Option<AdmittedSynthesizerPin>, ManagerOpError> {
        self.admit_synthesizer_pin(consult, round_zero, None).await
    }

    pub(crate) async fn admit_synthesizer_pin(
        &self,
        consult: &ConsultRecord,
        round_zero: Option<&PanelRoundRecord>,
        recovered: Option<EffectiveSynthesizerConfig>,
    ) -> Result<Option<AdmittedSynthesizerPin>, ManagerOpError> {
        let Some(pin) = recovered.or_else(|| consult_synthesizer_pin(consult, round_zero)) else {
            return Ok(None);
        };
        let completion = if consult.kind == ConsultKind::Spec {
            CompletionKind::SubmitTool
        } else {
            CompletionKind::FinalText
        };
        let admitted = match self
            .admit_consult_route_pin_inner(
                consult,
                &pin.model,
                pin.variant.as_deref(),
                completion,
                PinAdmissionRole::Synthesizer,
            )
            .await
        {
            Ok(admitted) => admitted,
            Err(error)
                if !synthesizer_pin_is_callers(consult, round_zero)
                    && provider_wall_synthesizer_pin(consult).is_none()
                    && temporary_chair_refusal(&error) =>
            {
                return self
                    .reselect_review_chair(consult, completion, &pin, &error)
                    .await
                    .map(Some);
            }
            // The chair's account can't pay. A chair routing chose may move to
            // the same model on another account (another key, or the
            // subscription rung of the consumer's ladder); a pin the caller set
            // for this consult never moves.
            Err(mut refused)
                if matches!(
                    refused.code,
                    SYNTHESIZER_ACCOUNT_REFUSED | PINNED_ROUTE_CREDIT_REFUSED
                ) =>
            {
                let credit_refused = refused.code == PINNED_ROUTE_CREDIT_REFUSED;
                refused.code = PINNED_SYNTHESIZER_REFUSED;
                if synthesizer_pin_is_callers(consult, round_zero) {
                    return Err(refused);
                }
                let replacement = if credit_refused {
                    self.admit_chair_after_credit_refusal(
                        consult,
                        &pin.model,
                        pin.variant.as_deref(),
                        completion,
                    )
                    .await?
                } else {
                    self.reselect_synthesizer_same_model(consult, &pin.model, &[])
                        .await?
                };
                return replacement.map(Some).ok_or(refused);
            }
            Err(error) => return Err(error),
        };
        Ok(Some(AdmittedSynthesizerPin {
            pin,
            capacity_key: admitted.capacity_key,
            prompt_params: admitted.prompt_params,
            decision_id: admitted.decision_id,
            decision_surface: admitted.decision_surface,
            credit_reselected_from: None,
            review_reselected_from: None,
        }))
    }

    pub async fn ensure_frozen_attempt_report_decision(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        attempt: &mut LlmAttemptRecord,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        let current = ports
            .store()
            .get_llm_attempt_lean(&attempt.attempt_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("attempt disappeared before pinned send"))?;
        let context = current
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or_else(|| json!({}));
        let already_admitted =
            context["decisionId"].is_string() || context["decisionID"].is_string();
        refresh_frozen_consult_body(ports, attempt, current)?;
        if already_admitted {
            return Ok(());
        }
        // A send may already have reached Broca without decision attribution.
        // Re-selecting now would falsely claim its admission carried a decision.
        if context.get("brocaSend").is_some() {
            return Ok(());
        }
        let route = frozen_attempt_route_key(attempt)
            .ok_or_else(|| ManagerOpError::invalid("frozen attempt names no pinned route"))?;
        let repaired = super::attempts::repaired_prepared_consult_body(attempt, consult.kind);
        let mut payload = serde_json::from_str::<Value>(
            repaired.as_deref().unwrap_or(&attempt.send_payload_json),
        )
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let frozen = payload
            .get("model")
            .cloned()
            .ok_or_else(|| ManagerOpError::invalid("frozen attempt names no model"))?;
        let completion = if payload[prefrontal_base::structured_output::SEND_FIELD]["mode"]
            == "submit_tool"
            || payload["tools"]
                .as_array()
                .is_some_and(|tools| !tools.is_empty())
        {
            CompletionKind::SubmitTool
        } else {
            CompletionKind::FinalText
        };
        let admitted = self
            .admit_consult_route_pin_inner(
                consult,
                &route,
                frozen["variant"].as_str(),
                completion,
                if context["spendWaitPredecessor"].is_string() {
                    PinAdmissionRole::SpendWait
                } else if review_reseat::review_seat(attempt) {
                    PinAdmissionRole::ReviewSeat
                } else {
                    PinAdmissionRole::Other
                },
            )
            .await?;
        let chosen: Value = serde_json::from_str(&admitted.model_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        if admitted.decision_surface == prefrontal_base::routing_cooldown::DecisionSurface::V1 {
            ports
                .store()
                .routing_report_register_decision(
                    &admitted.decision_id,
                    admitted.prompt_params["project_id"].as_str(),
                    now,
                )
                .map_err(ManagerOpError::store)?;
        }
        if admitted.route_key != route
            || !prefrontal_base::routing_report::frozen_model_matches(&frozen, &chosen)
        {
            let end = serde_json::to_string(&prefrontal_base::routing_report::end_report(
                &admitted.decision_id,
                RouteOutcome::Cancelled,
                None,
            ))
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
            ports
                .store()
                .routing_report_end(
                    &admitted.decision_id,
                    &format!("pin:{}", attempt.attempt_id),
                    &attempt.attempt_id,
                    &end,
                    now,
                    0,
                    false,
                )
                .map_err(ManagerOpError::store)?;
            return Err(ManagerOpError::executor("pinned_route_refused: admitted route, variant, runner or chosen tier differs from the frozen attempt"));
        }
        if let Some(runner) = chosen.get("runner") {
            if payload["model"].is_string() {
                payload["model"] = chosen.clone();
            } else {
                payload["model"]["runner"] = runner.clone();
            }
            // Frozen wire payloads can carry the old credential pin at the top level or
            // beside the native model, not only inside a routing runner object.
            if let Some(auth) = runner.get("auth") {
                payload["auth"] = auth.clone();
            } else if let Some(object) = payload.as_object_mut() {
                object.remove("auth");
            }
            if let Some(model) = payload["model"].as_object_mut() {
                model.remove("auth");
            }
        }
        if context["spendWaitPredecessor"].is_string()
            && admitted.decision_surface == prefrontal_base::routing_cooldown::DecisionSurface::V1
        {
            let (provider, model) = split_route_key(&route)?;
            prefrontal_base::llm_runner_consumer::attach_routing_send(
                &mut payload,
                &admitted.decision_id,
                &provider,
                &model,
            );
        }
        let admitted_payload = payload.to_string();
        if ports
            .store()
            .set_prepared_attempt_route_admission(
                &attempt.attempt_id,
                &admitted.decision_id,
                admitted.decision_surface.as_str(),
                admitted.prompt_params["project_id"].as_str(),
                Some(&admitted_payload),
            )
            .map_err(ManagerOpError::store)?
        {
            attempt.payload_digest =
                payload_digest(&admitted_payload).map_err(ManagerOpError::corrupt)?;
            attempt.send_payload_json = admitted_payload;
        } else {
            let _ = self
                .ctx
                .route_cooldown_recorder
                .cancel_route_decision(&admitted.decision_id)
                .await;
        }
        let fresh = ports
            .store()
            .get_llm_attempt_lean(&attempt.attempt_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("attempt disappeared before pinned send"))?;
        if fresh.state != LlmAttemptState::Prepared {
            return Err(ManagerOpError::executor(
                "attempt changed before pinned send",
            ));
        }
        refresh_frozen_consult_body(ports, attempt, fresh)
    }

    pub async fn admit_frozen_consult_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult: &prefrontal_core::consult::ConsultRecord,
        attempt: &mut LlmAttemptRecord,
        now: i64,
    ) -> bool {
        let prior = RoutingWait::from_error_json(attempt.error_json.as_deref())
            .or_else(|| RoutingWait::from_budget_context(attempt.registry_context_json.as_deref()));
        if self.prepared_selection_readiness_pending(ports.as_ref(), attempt, prior.as_ref(), now) {
            return false;
        }
        let Err(error) = self
            .ensure_frozen_attempt_report_decision(ports.as_ref(), consult, attempt, now)
            .await
        else {
            return true;
        };
        if repository_session::context(attempt)["spendWaitPredecessor"].is_string() {
            self.defer_blocked_prepared_send(
                ports.as_ref(),
                attempt,
                error.code,
                error.message,
                now,
            );
            return false;
        }
        // The limit counts only while the computer is awake, and nothing asked Routing while core
        // was stopped. So the seat fails only after this question, not when its time is up.
        let awake = &self.work.awake;
        let outage = prior.as_ref().filter(|wait| wait.reason == ROUTING_OUTAGE);
        let clock = match (outage, outage_since(&error.message)) {
            (Some(wait), _) => awake.outage_clock(wait, now),
            (None, Some(since)) => awake.clock_since(since, now),
            (None, None) => now,
        };
        if is_routing_outage(&error.message) && outage.is_some_and(|wait| clock >= wait.deadline) {
            let evidence = json!({"code":"pinned_route_refused","detail":error.message});
            let _ = ports.store().fail_llm_attempt_send(
                &attempt.attempt_id,
                &evidence.to_string(),
                now,
            );
            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            return false;
        }
        if let Some(mut wait) = RoutingWait::routing_outage(
            &error.message,
            clock,
            prior.as_ref().map_or(i64::MAX, |wait| wait.deadline),
            attempt.probe_attempts,
        ) {
            wait.retry_at += now - clock;
            let mut evidence: Value =
                serde_json::from_str(&wait.error_json()).expect("routing wait is JSON");
            evidence["detail"] = json!(error.message);
            attempt_write_applied(
                &attempt.attempt_id,
                "routing outage deferral",
                ports.store().defer_routing_attempt(
                    &attempt.attempt_id,
                    &evidence.to_string(),
                    wait.retry_at,
                ),
            );
            ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
            return false;
        }
        if self.defer_prepared_selection_readiness(
            ports.as_ref(),
            attempt,
            prior.as_ref(),
            &error.message,
            now,
        ) {
            return false;
        }
        if error.code == prefrontal_base::routing_wait::PINNED_ROUTE_WAITING {
            let prior = prior.filter(|wait| wait.reason != ROUTING_OUTAGE);
            let refusal = prefrontal_base::routing_wait::RoutingWait::pinned_route_after(
                error.code,
                &error.message,
                now,
                attempt.probe_attempts,
            );
            if let Some(mut refusal) = refusal {
                // A retry after an account-limit refusal shares its predecessor's
                // deadline; refusing a fresh admission must not restart that budget.
                let mut detail = attempt
                    .error_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .and_then(|value| value.get("provider").cloned())
                    .unwrap_or_else(|| json!({}));
                if let Some(object) = detail.as_object_mut() {
                    object.remove("provider_code");
                }
                if !refusal.provider_gave_no_reset {
                    if let Some(hold) = &refusal.pinned_route {
                        detail["resets_at_ms"] =
                            json!(refusal.provider_resets_at_ms.unwrap_or(hold.resets_at_ms));
                        if let Some(object) = detail.as_object_mut() {
                            object.remove("retry_after_secs");
                            object.remove("retry_after_ms");
                        }
                    }
                }
                let provider = consult_route_identity(attempt)
                    .map(|(route, _)| route.split('/').next().unwrap_or("").to_string())
                    .unwrap_or_default();
                let recorder = prefrontal_base::routing_cooldown::context_recorder(
                    &self.ctx.route_cooldown_recorder,
                    attempt.registry_context_json.as_deref(),
                );
                let deadline = prior.as_ref().map_or_else(
                    || now.saturating_add(prefrontal_base::routing_wait::MAX_ROUTING_WAIT_MS),
                    |wait| wait.deadline,
                );
                // A fresh prepared attempt can be refused before it has any
                // wait evidence. Persist its next recheck just like a retry.
                refusal.deadline = deadline;
                refusal.retry_at = refusal.retry_at.min(deadline);
                let mut wait = prefrontal_base::routing_wait::account_wait_with_routing(
                    Some(recorder.as_ref()),
                    &provider,
                    &refusal.reason,
                    Some(&detail),
                    now,
                    deadline,
                    attempt.probe_attempts,
                )
                .await
                .unwrap_or(refusal);
                wait.recheck_consult_account(now);
                let exhausted = now >= wait.deadline || wait.retry_at > wait.deadline;
                let mut evidence: Value = serde_json::from_str(&if exhausted {
                    wait.expired_json()
                } else {
                    wait.error_json()
                })
                .expect("routing wait is JSON");
                evidence["provider"] = detail;
                if exhausted {
                    attempt_write_applied(
                        &attempt.attempt_id,
                        "pinned account wait exhausted",
                        ports.store().fail_llm_attempt_send(
                            &attempt.attempt_id,
                            &evidence.to_string(),
                            now,
                        ),
                    );
                    self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                } else {
                    attempt_write_applied(
                        &attempt.attempt_id,
                        "pinned account routing deferral",
                        ports.store().defer_routing_attempt(
                            &attempt.attempt_id,
                            &evidence.to_string(),
                            wait.retry_at,
                        ),
                    );
                    ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
                }
                return false;
            }
            let _ = ports.store().reschedule_llm_attempt(
                &attempt.attempt_id,
                prefrontal_base::routing_wait::account_recheck_at(
                    now,
                    prior.as_ref().map_or_else(
                        || now.saturating_add(prefrontal_base::routing_wait::MAX_ROUTING_WAIT_MS),
                        |wait| wait.deadline,
                    ),
                    attempt.probe_attempts,
                ),
                now,
            );
        } else {
            let mut evidence = json!({"code":"pinned_route_refused","detail":error.message});
            if error.code == "pinned_route_refused" && review_reseat::review_seat(attempt) {
                review_reseat::PreStartSeatRefusal::PinAdmission.record(&mut evidence);
            }
            let _ = ports.store().fail_llm_attempt_send(
                &attempt.attempt_id,
                &evidence.to_string(),
                now,
            );
            if error.code == "pinned_route_refused" && review_reseat::review_seat(attempt) {
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            }
        }
        false
    }

    /// Ask routing to admit one exact `provider/model` route for a consult
    /// dispatch, omitting fallback so routing never substitutes
    /// another model. Used for the synthesizer pin and for any leg that would
    /// otherwise replay a route frozen on an earlier attempt: the admitted
    /// `prompt_params` carry routing's current Broca runner, including the
    /// credential pin (`runner.auth`) that an aliased provider such as a paid
    /// API-key pool needs on every send. A runner frozen earlier may name a key
    /// routing has since fenced, so it is never reused.
    ///
    /// A timed refusal or an account limit returns
    /// [`crate::routing_wait::PINNED_ROUTE_WAITING`]. The drive loop holds the
    /// work until the reset, or rechecks an account limit with no named reset.
    /// Other refusals fail the pass naming the route and routing's cause.
    pub async fn admit_consult_route_pin(
        &self,
        consult: &prefrontal_core::consult::ConsultRecord,
        route: &str,
        variant: Option<&str>,
        completion: CompletionKind,
    ) -> Result<AdmittedConsultRoute, ManagerOpError> {
        self.admit_consult_route_pin_inner(
            consult,
            route,
            variant,
            completion,
            PinAdmissionRole::Other,
        )
        .await
    }

    async fn admit_consult_route_pin_inner(
        &self,
        consult: &prefrontal_core::consult::ConsultRecord,
        route: &str,
        variant: Option<&str>,
        completion: CompletionKind,
        role: PinAdmissionRole,
    ) -> Result<AdmittedConsultRoute, ManagerOpError> {
        let mut requested = json!({ "model": route });
        if let Some(variant) = variant {
            requested["variant"] = json!(variant);
        }
        let mut input = synthesizer_route_input(consult, completion, Some(requested), &[])?;
        if role == PinAdmissionRole::SpendWait {
            input.cost = None;
        }
        let restricted = input.cost.is_some();
        let selection = self
            .ctx
            .route_cooldown_recorder
            .select_route_pin_only(input)
            .await
            .or_else(|error| {
                // Some routing account refusals are returned directly rather
                // than wrapped as a rejected model pin.
                if let Some(refusal) = prefrontal_base::routing_cooldown::v1_select_refusal(&error)
                    .filter(|refusal| {
                        (role == PinAdmissionRole::ReviewSeat
                            && prefrontal_base::routing_wait::account_refusal_code(
                                refusal.code.as_str(),
                            ))
                            || (role != PinAdmissionRole::ReviewSeat
                                && account_pin_refusal(refusal.code.as_str()))
                    })
                {
                    return Ok(
                        prefrontal_base::routing_cooldown::PinOnlySelection::Rejected(
                            prefrontal_base::routing_cooldown::PinRejection {
                                cause: refusal.code.to_string(),
                                until_ms: refusal
                                    .wait_until_ms()
                                    .and_then(|at| i64::try_from(at).ok()),
                            },
                        ),
                    );
                }
                Err(error)
            })
            .map_err(ManagerOpError::executor)?;
        match selection {
            prefrontal_base::routing_cooldown::PinOnlySelection::Admitted(mut result) => {
                result
                    .selected
                    .broca_runner()
                    .map_err(ManagerOpError::executor)?;
                if restricted {
                    if !self
                        .runner_honors_cost(&result.selected.prompt_params)
                        .await
                    {
                        self.ctx
                            .route_cooldown_recorder
                            .cancel_route_decision(&result.decision_id)
                            .await
                            .map_err(ManagerOpError::executor)?;
                        // Say no runner available for this decision can honor its restriction.
                        return Err(ManagerOpError::executor("TODO_HEAD_TEXT"));
                    }
                    result.selected.prompt_params[super::spend_recovery::RESTRICTED_SEAT] =
                        json!(true);
                }
                Ok(AdmittedConsultRoute {
                    route_key: result.selected.route_key.clone(),
                    model_json: selected_model_json(&result.selected),
                    capacity_key: result.selected.capacity_key,
                    prompt_params: result.selected.prompt_params,
                    decision_id: result.decision_id,
                    decision_surface: result.decision_surface,
                })
            }
            prefrontal_base::routing_cooldown::PinOnlySelection::Rejected(rejection) => {
                // A pin never falls back. A dated wall or an account limit
                // holds the work without spending the drive-failure budget.
                if let Some(until_ms) = rejection.until_ms {
                    return Err(ManagerOpError {
                        code: prefrontal_base::routing_wait::PINNED_ROUTE_WAITING,
                        message: prefrontal_base::routing_wait::pinned_route_waiting_message(
                            route,
                            &rejection.cause,
                            until_ms,
                        ),
                    });
                }
                if role == PinAdmissionRole::Synthesizer && permanent_pin_refusal(&rejection.cause)
                {
                    let mut refused = synthesizer_pin_refused(consult, route, &rejection.cause);
                    if rejection.cause == "credential_billing_exhausted" {
                        refused.code = PINNED_ROUTE_CREDIT_REFUSED;
                    } else if account_pin_refusal(&rejection.cause) {
                        refused.code = SYNTHESIZER_ACCOUNT_REFUSED;
                    }
                    return Err(refused);
                }
                let message = prefrontal_base::routing_wait::pinned_route_rejected_message(
                    route,
                    &rejection.cause,
                );
                let code = if role == PinAdmissionRole::ReviewSeat {
                    "pinned_route_refused"
                } else if rejection.cause == "credential_billing_exhausted" {
                    PINNED_ROUTE_CREDIT_REFUSED
                } else if account_pin_refusal(&rejection.cause) {
                    PINNED_ROUTE_ACCOUNT_REFUSED
                } else if prefrontal_base::routing_wait::account_refusal_code(&rejection.cause)
                    || rejection.cause == "quota_exhausted"
                {
                    prefrontal_base::routing_wait::PINNED_ROUTE_WAITING
                } else {
                    return Err(ManagerOpError::executor(message));
                };
                Err(ManagerOpError { code, message })
            }
        }
    }

    /// A consult's stored round-0 panel record, if one exists.
    pub fn consult_round_zero(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
    ) -> Result<Option<PanelRoundRecord>, ManagerOpError> {
        Ok(ports
            .store()
            .list_panel_rounds(consult_id)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .find(|round| round.round == 0))
    }

    /// Attach the routing decision and remove app-owned model limits and
    /// temperature overrides from a prepared attempt's frozen payload.
    pub fn consult_send_payload_for_dispatch(
        &self,
        attempt: &LlmAttemptRecord,
    ) -> Result<String, ManagerOpError> {
        let mut payload: Value = serde_json::from_str(&attempt.send_payload_json)
            .map_err(|error| ManagerOpError::corrupt(format!("frozen payload: {error}")))?;
        let context = attempt
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or_default();
        if let Some(decision) = context["decisionId"]
            .as_str()
            .or_else(|| context["decisionID"].as_str())
        {
            payload["route_decision_id"] = json!(decision);
        }
        prefrontal_base::llm_runner_consumer::send_policy::remove_model_limits(&mut payload);
        // Recovery can replay saved send payloads created before provider default
        // temperatures were honored. Apply the policy to those sends and retries.
        if let Some(generation) = payload.get_mut("generation").and_then(Value::as_object_mut) {
            generation.remove("temperature");
        }
        Ok(payload.to_string())
    }

    pub async fn select_and_enter_fanout(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let executed = executed_plan(snapshot)?;
        if executed.gather
            && (snapshot.consult.gather_done_at.is_some() || snapshot.consult.gatherer_failed)
            && caller_named_specific_files(&snapshot.consult)
            && ports
                .store()
                .list_consult_evidence(&snapshot.consult.consult_id, None)
                .map_err(|error| ManagerOpError::store(error))?
                .is_empty()
        {
            // A starved consult can otherwise seat a panel and publish a verdict-shaped
            // artifact that says nothing about the named files the caller requested.
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                "evidence_starved",
                None,
            )
            .await?;
            return Ok(false);
        }
        let frozen_rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?;
        // Replay the durable round-zero selection after a crash or duplicate drive
        // instead of selecting new members under the current routing policy.

        if let Some(frozen) = frozen_rounds
            .iter()
            .find(|round| round.round == 0)
            .filter(|round| {
                round
                    .shortfall_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .is_some_and(|value| value["code"] == "package_unmeetable")
                    || serde_json::from_str::<Vec<Option<Value>>>(&round.panel_json)
                        .map(|slots| slots.iter().any(Option::is_some))
                        .unwrap_or(false)
            })
        {
            let seated = serde_json::from_str::<Vec<Option<Value>>>(&frozen.panel_json)
                .map(|slots| slots.iter().flatten().count())
                .unwrap_or(0);
            let shortfall = frozen
                .shortfall_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
            // Judge the replayed seats against the width routing chose when it
            // seated round 0. Only a record stored before routing recorded a
            // width falls back to its roster width or the classifier's size.
            let requested = match round_zero_policy_width(Some(frozen))? {
                Some(width) => width,
                None => shortfall
                    .as_ref()
                    .and_then(|value| value.get("rosterWidth"))
                    .and_then(Value::as_u64)
                    .map(|value| value as usize)
                    .unwrap_or_else(|| executed.panel_spec.size.unwrap_or(1).max(1)),
            };
            if self
                .refuse_package_seating(
                    ports.clone(),
                    snapshot,
                    shortfall.as_ref(),
                    requested,
                    seated,
                )
                .await?
            {
                return Ok(false);
            }
            if self.park_spec_seating_shortfall(
                ports.as_ref(),
                snapshot,
                requested,
                seated,
                shortfall.as_ref(),
                now_ms(),
            )? {
                return Ok(false);
            }
            return self
                .enter_fanout_with_panel(
                    ports.clone(),
                    snapshot,
                    PanelRoundInput {
                        consult_id: snapshot.consult.consult_id.clone(),
                        round: frozen.round,
                        panel_json: frozen.panel_json.clone(),
                        runner_up_json: frozen.runner_up_json.clone(),
                        admission_snapshot_ref: frozen.admission_snapshot_ref.clone(),
                        shortfall_json: frozen.shortfall_json.clone(),
                        selection_meta_json: frozen.selection_meta_json.clone(),
                    },
                )
                .await;
        }
        match self
            .select_round_zero_panel(ports.clone(), snapshot, frozen_rounds.is_empty())
            .await?
        {
            RoundZeroSelection::Stopped(advanced) => Ok(advanced),
            RoundZeroSelection::Fresh(panel) => {
                self.enter_fanout_with_panel(ports.clone(), snapshot, panel)
                    .await
            }
        }
    }

    /// Select round 0's panel for a verdict consult before its gatherer runs, so the
    /// evidence package ceiling comes from the seats that will actually read it and
    /// named files that cannot fit them are refused before any gather or seat is paid
    /// for. The selection is recorded as the frozen round-0 panel, which fanout later
    /// replays. Returns `Some(advanced)` when the consult stopped here and `None` when
    /// the gather may start.
    pub async fn preselect_panel_before_gather(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<Option<bool>, ManagerOpError> {
        if ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?
            .iter()
            .any(|round| round.round == 0)
        {
            return Ok(None);
        }
        match self
            .select_round_zero_panel(ports.clone(), snapshot, true)
            .await?
        {
            RoundZeroSelection::Stopped(advanced) => Ok(Some(advanced)),
            RoundZeroSelection::Fresh(panel) => {
                let expected_phase = ConsultPhase::parse(snapshot.consult.phase.token())
                    .ok_or_else(|| {
                        ManagerOpError::corrupt(
                            "consult has an unparseable phase while preselecting its panel",
                        )
                    })?;
                match ports
                    .store()
                    .record_panel_selection(
                        expected_phase,
                        snapshot.consult.phase_epoch,
                        &panel,
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error))?
                {
                    FenceOutcome::Applied(_) => Ok(None),
                    FenceOutcome::Lost => Ok(Some(false)),
                }
            }
        }
    }

    /// Use the same routing request to select panel members and to estimate the
    /// evidence capacity those members provide before seating.
    pub fn round_zero_select_input(
        &self,
        snapshot: &ConsultSnapshot,
        executed: &ClassifiedPlan,
    ) -> Result<(RouteSelectPanelInput, usize), ManagerOpError> {
        let available_models = serde_json::from_str(&snapshot.consult.available_models_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let mut exclude_route_keys: Vec<String> =
            serde_json::from_str(&snapshot.consult.exclude_route_keys_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        if let Some(panel_exclusions) = serde_json::from_str::<Value>(&snapshot.consult.prompt_json)
            .ok()
            .and_then(|prompt| prompt.get("refirePanelExclusions").cloned())
        {
            let panel_exclusions: Vec<String> = serde_json::from_value(panel_exclusions)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            exclude_route_keys.extend(panel_exclusions);
        }
        let subscription_keys = serde_json::from_str(&snapshot.consult.subscription_keys_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let requested_panel_size = executed.panel_spec.size.unwrap_or(1).max(1);
        let input = RouteSelectPanelInput {
            cost: super::spend_recovery::cost(&snapshot.consult, now_ms()),
            consumer: prefrontal_core::module_name!(".athena").to_string(),
            project_root: Some(snapshot.consult.caller_directory.clone()),
            package_tokens: None,
            task_id: snapshot.consult.consult_id.clone(),
            seed: None,
            // Panel members always dispatch through Broca, so the caller's host
            // provider list must not determine their availability.
            substrate: WorkerSubstrate::Broca,
            panel_spec: json!({
                "diversity": executed.panel_spec.diversity.as_deref().unwrap_or("family"),
                "class": normalized_panel_class(&executed.class),
                "temperatureSpread": executed.panel_spec.temperature_spread,
            }),
            exclude_route_keys,
            required_capabilities: None,
            available_models,
            subscription_keys,
            send_id: None,
        };
        Ok((input, requested_panel_size))
    }

    /// Ask routing for the chair the way round-0 seating does: an unpinned
    /// select for the synthesizer consumer, so routing applies that consumer's
    /// own settings (a pin or a ladder of routes).
    pub(super) async fn select_synthesizer_route(
        &self,
        consult: &prefrontal_core::consult::ConsultRecord,
        completion: CompletionKind,
        exclude: &[String],
    ) -> Result<prefrontal_base::routing_cooldown::RouteSelectResult, ManagerOpError> {
        self.ctx
            .route_cooldown_recorder
            .select_route(synthesizer_route_input(consult, completion, None, exclude)?)
            .await
            .map_err(ManagerOpError::executor)
    }

    /// Ask routing for the chair again after the account behind `chair_route`
    /// refused it, and keep the answer only when it is the same model, on any
    /// provider (an `anthropic-platform` API key's model may come back on the
    /// `anthropic` subscription). `None` when routing answers a different model
    /// or nothing: the chair is never swapped for another model. A routing wait
    /// or outage is returned as the error it is, so the work holds for it.
    pub async fn reselect_synthesizer_same_model(
        &self,
        consult: &prefrontal_core::consult::ConsultRecord,
        chair_route: &str,
        exclude: &[String],
    ) -> Result<Option<AdmittedSynthesizerPin>, ManagerOpError> {
        let completion = if consult.kind == ConsultKind::Spec {
            CompletionKind::SubmitTool
        } else {
            CompletionKind::FinalText
        };
        self.reselect_synthesizer_same_model_excluding(consult, chair_route, completion, exclude)
            .await
    }

    pub(crate) async fn reselect_synthesizer_same_model_excluding(
        &self,
        consult: &prefrontal_core::consult::ConsultRecord,
        chair_route: &str,
        completion: CompletionKind,
        exclude: &[String],
    ) -> Result<Option<AdmittedSynthesizerPin>, ManagerOpError> {
        let selection = match self
            .select_synthesizer_route(consult, completion, exclude)
            .await
        {
            Ok(selection) => selection,
            Err(error)
                if RoutingWait::select(&error.message, 0, i64::MAX).is_some()
                    || is_routing_outage(&error.message) =>
            {
                return Err(error)
            }
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] chair re-select after an account refusal found no route; the seat keeps its refusal: consult={} chair={chair_route} error={}",
                    consult.consult_id, error.message
                );
                return Ok(None);
            }
        };
        let route = selection.selected.route_key.clone();
        let usable =
            same_chair_model(&route, chair_route) && selection.selected.broca_runner().is_ok();
        if !usable {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] chair re-select answered another model or no Model Runner route; the seat keeps its refusal: consult={} chair={chair_route} answer={route}",
                consult.consult_id
            );
            self.ctx
                .route_cooldown_recorder
                .cancel_route_decision(&selection.decision_id)
                .await
                .map_err(ManagerOpError::executor)?;
            return Ok(None);
        }
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] chair moved to the same model on another account after an account refusal: consult={} from={chair_route} to={route}",
            consult.consult_id
        );
        Ok(Some(AdmittedSynthesizerPin {
            pin: EffectiveSynthesizerConfig {
                model: route,
                variant: selection.selected.prompt_params["variant"]
                    .as_str()
                    .map(str::to_owned),
            },
            capacity_key: selection.selected.capacity_key,
            prompt_params: selection.selected.prompt_params,
            decision_id: selection.decision_id,
            decision_surface: selection.decision_surface,
            credit_reselected_from: None,
            review_reselected_from: None,
        }))
    }

    /// Retry the aggregator or spec merge seat on the model whose account was
    /// refused, whether the refusal came from the first send or a later turn.
    /// An explicit caller pin never moves. Report the refusal before selecting
    /// again, and allow only one re-selection for the model in this seat.
    pub async fn reselect_chair_after_account_refusal(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        round_zero: Option<&PanelRoundRecord>,
        seat_attempts: &[&LlmAttemptRecord],
        refused: &LlmAttemptRecord,
    ) -> Result<Option<AdmittedSynthesizerPin>, ManagerOpError> {
        if !(attempt_billing_exhausted(refused)
            || review_reseat::account_refused_attempt(refused.error_json.as_deref()))
            || synthesizer_pin_is_callers(consult, round_zero)
        {
            return Ok(None);
        }
        let Some(route) = frozen_attempt_route_key(refused) else {
            return Ok(None);
        };
        if consult_synthesizer_pin(consult, round_zero)
            .is_some_and(|chair| !same_chair_model(&route, &chair.model))
        {
            return Ok(None);
        }
        if attempt_billing_exhausted(refused) {
            let completion = if consult.kind == ConsultKind::Spec {
                CompletionKind::SubmitTool
            } else {
                CompletionKind::FinalText
            };
            return self
                .retry_chair_after_billing(ports, consult, seat_attempts, refused, completion)
                .await;
        }
        let on_chair_model = |attempt: &LlmAttemptRecord| {
            frozen_attempt_route_key(attempt).is_some_and(|key| same_chair_model(&key, &route))
        };
        let account_refusals = seat_attempts
            .iter()
            .filter(|attempt| {
                on_chair_model(attempt)
                    && review_reseat::account_refused_attempt(attempt.error_json.as_deref())
            })
            .count();
        if account_refusals > 1 {
            return Ok(None);
        }
        self.reselect_chair_once_reported(ports, consult, refused, &route)
            .await
    }

    /// Run a fresh round-0 selection and apply every refusal that must come before a
    /// seat is sent anything: an exhausted or unmeetable panel, and named files that do
    /// not fit the selected seats.
    async fn select_round_zero_panel(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        no_frozen_panel: bool,
    ) -> Result<RoundZeroSelection, ManagerOpError> {
        let fresh = no_frozen_panel
            && !snapshot.attempts.iter().any(|attempt| {
                matches!(
                    attempt.phase,
                    ConsultPhase::Fanout | ConsultPhase::Synthesize
                )
            });
        let executed = executed_plan(snapshot)?;
        let (mut input, requested_panel_size) =
            self.round_zero_select_input(snapshot, &executed)?;
        let package_tokens = self
            .consult_seating_package_tokens(ports.as_ref(), snapshot)
            .await?;
        input.package_tokens = Some(package_tokens);
        if has_pictures_to_show(ports.store().as_ref(), &snapshot.consult, i64::MAX)? {
            if let Ok(consumer) = self
                .work
                .llm_runner_consumer_for_substrate(input.substrate)
                .await
            {
                if consumer.adopt_open_advertised().await {
                    // Routing seats image-capable routes first and fills remaining slots
                    // without the image requirement. Keep the usual panel width and exclusions.
                    input.required_capabilities = Some(json!({"vision": true}));
                }
            }
        }
        let mut selection = self
            .ctx
            .route_cooldown_recorder
            .select_panel(input)
            .await
            .map_err(|message| {
                if fresh {
                    fresh_selection_error(message)
                } else {
                    ManagerOpError::executor(message)
                }
            })?;
        // Each seat runs the variant routing chose for it, recorded with the
        // member in the stored panel (runner-ups too, for later promotion).
        selection.adopt_routed_seat_variants();
        let mut selected_snapshot = snapshot.clone();
        if let (Some(view), Some(policy)) = (
            selected_snapshot.plan_view.as_mut(),
            selection.policy.as_ref(),
        ) {
            view.apply_selection_policy(policy);
        }
        let snapshot = &selected_snapshot;
        let policy_size = selection
            .policy
            .as_ref()
            .map(prefrontal_core::consult::plan_view::seated_policy_width)
            .transpose()
            .map_err(ManagerOpError::corrupt)?
            .flatten();
        // Breadth is judged against routing's returned width; the classifier's
        // size is used only when a reply carries no width at all.
        let requested_panel_size = policy_size.unwrap_or(requested_panel_size);
        let selection_shortfall = selection.shortfall.clone();
        if snapshot.consult.kind == ConsultKind::Spec
            && selection.members.is_empty()
            && selection_shortfall.is_none()
        {
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                "panel_exhausted",
                None,
            )
            .await?;
            return Ok(RoundZeroSelection::Stopped(false));
        }
        let refuse_unmeetable_width = (snapshot.consult.kind == ConsultKind::Spec
            && selection.members.len() < requested_panel_size.min(2))
            || ((requested_panel_size >= 2
                && selection.members.len() == 1
                && selection_shortfall
                    .as_ref()
                    .and_then(|shortfall| shortfall.get("code"))
                    .and_then(Value::as_str)
                    == Some("diversity_unmeetable"))
                && (snapshot.consult.kind == ConsultKind::Spec
                    || ConsultClass::parse_alias(&executed.class) == Some(ConsultClass::Audit)));
        let mut panel_slots = Vec::new();
        for (index, member) in selection.members.into_iter().enumerate() {
            let slot = member.prompt_params["panel_slot"]
                .as_u64()
                .map(|slot| slot as usize)
                .unwrap_or(index);
            if panel_slots.len() <= slot {
                panel_slots.resize(slot + 1, None);
            }
            panel_slots[slot] = Some(member);
        }
        let mut panel = PanelRoundInput {
            consult_id: snapshot.consult.consult_id.clone(),
            round: 0,
            panel_json: serde_json::to_string(&panel_slots)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
            runner_up_json: serde_json::to_string(&selection.runner_up)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
            admission_snapshot_ref: selection.decision_id,
            shortfall_json: selection_shortfall.as_ref().map(Value::to_string),
            selection_meta_json: selection.policy.map(|value| value.to_string()),
        };
        let package_refused = selection_shortfall
            .as_ref()
            .is_some_and(|shortfall| shortfall["code"] == "package_unmeetable")
            && (snapshot.consult.kind != ConsultKind::Spec
                || panel_slots.iter().flatten().count() < requested_panel_size.min(2));
        let breadth_refused = snapshot.consult.kind != ConsultKind::Spec
            && (panel_slots.len() < minimum_surviving_breadth(requested_panel_size)
                || refuse_unmeetable_width);
        // A temporary shortfall is selected again without freezing the partial panel.
        let seated = panel_slots.iter().flatten().count();
        let short_of_width = if snapshot.consult.kind == ConsultKind::Spec {
            seated < requested_panel_size.min(2)
        } else {
            seated < minimum_surviving_breadth(requested_panel_size)
        };
        if short_of_width {
            if let Some(error) = panel_model_wait_error(selection_shortfall.as_ref()) {
                return Err(ManagerOpError::executor(error));
            }
        }
        // Refusal records do not seat anyone. Any record that can later be
        // replayed as a seating must already contain the independently chosen chair.
        if !package_refused && !breadth_refused {
            let (chair, pinned) = match self
                .select_consult_synthesizer(&snapshot.consult, fresh)
                .await
            {
                Ok(chair) => chair,
                Err(error)
                    if prefrontal_base::routing_wait::RoutingWait::select_for_review(
                        &error.message,
                        0,
                        None,
                    )
                    .is_some() =>
                {
                    return Err(error);
                }
                Err(error) => {
                    if snapshot.consult.kind == ConsultKind::Spec {
                        let phase = CampaignPhase::parse(snapshot.consult.phase.token())
                            .ok_or_else(|| {
                                ManagerOpError::corrupt("unknown campaign seating phase")
                            })?;
                        self.fail_spec_consult(ports.as_ref(), snapshot, phase, &error.message)
                            .await?;
                    } else {
                        self.terminalize_consult(
                            ports.clone(),
                            snapshot,
                            ConsultPhase::Failed,
                            &error.message,
                            None,
                        )
                        .await?;
                    }
                    return Ok(RoundZeroSelection::Stopped(false));
                }
            };
            let mut meta = panel
                .selection_meta_json
                .as_deref()
                .map(serde_json::from_str::<Value>)
                .transpose()
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?
                .unwrap_or_else(|| json!({}));
            if !meta["pins"].is_object() {
                meta["pins"] = json!({});
            }
            meta["pins"]["synthesizer"] = json!(chair);
            if pinned {
                meta["pins"]["synthesizerPinnedByOperator"] = json!(true);
            }
            panel.selection_meta_json = Some(meta.to_string());
        }
        if snapshot.consult.kind == ConsultKind::Spec {
            crate::consult::panel_seating::record_routing_shortfall(
                &mut panel,
                requested_panel_size,
                &panel_slots.iter().map(Option::is_some).collect::<Vec<_>>(),
            )
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        }
        let mut selection_shortfall = panel
            .shortfall_json
            .as_deref()
            .map(serde_json::from_str::<Value>)
            .transpose()
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        if let Some(shortfall) = selection_shortfall.as_mut().filter(|value| {
            snapshot.consult.kind == ConsultKind::Spec && value["code"] == "package_unmeetable"
        }) {
            shortfall["packageDiagnostics"] = self
                .package_seating_diagnostics(ports.as_ref(), snapshot, &panel_slots, package_tokens)
                .await?;
            panel.shortfall_json = Some(shortfall.to_string());
        }
        if selection_shortfall
            .as_ref()
            .and_then(|value| value.get("code"))
            .and_then(Value::as_str)
            == Some("package_unmeetable")
        {
            let outcome = ports
                .store()
                .record_panel_selection_in_phase(
                    snapshot.consult.phase,
                    snapshot.consult.phase_epoch,
                    &panel,
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
            if !matches!(outcome, FenceOutcome::Applied(true)) {
                return Ok(RoundZeroSelection::Stopped(false));
            }
            if self
                .refuse_package_seating(
                    ports.clone(),
                    snapshot,
                    selection_shortfall.as_ref(),
                    requested_panel_size,
                    panel_slots.iter().flatten().count(),
                )
                .await?
            {
                return Ok(RoundZeroSelection::Stopped(false));
            }
        }
        // Require enough members for the size routing's class policy requested.
        // A policy requesting one member is complete with one; a wider policy
        // reduced to one member must still fail the minimum-breadth check.
        if snapshot.consult.kind != ConsultKind::Spec
            && panel_slots.len() < minimum_surviving_breadth(requested_panel_size)
        {
            let outcome = ports
                .store()
                .record_panel_selection(
                    ConsultPhase::parse(snapshot.consult.phase.token())
                        .ok_or_else(|| ManagerOpError::corrupt("unknown seating phase"))?,
                    snapshot.consult.phase_epoch,
                    &panel,
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
            if !matches!(outcome, FenceOutcome::Applied(true)) {
                return Ok(RoundZeroSelection::Stopped(false));
            }
            let mut refusal = selection_shortfall.clone().unwrap_or_else(|| json!({}));
            refusal["code"] = json!("panel_unavailable");
            refusal["requested"] = json!(requested_panel_size);
            refusal["seated"] = json!(panel_slots.len());
            refusal["earliestResetAtMs"] =
                json!(earliest_panel_reset(selection_shortfall.as_ref()));
            refusal["detail"] = json!(format!(
                "{}; routing's earliest next check at {}",
                panel_shortfall_text(
                    Some(requested_panel_size),
                    Some(panel_slots.len()),
                    &refusal
                )
                .unwrap_or_else(|| format!(
                    "only {} of {requested_panel_size} seats available",
                    panel_slots.len()
                )),
                earliest_panel_reset(selection_shortfall.as_ref())
                    .map(|time| time.to_string())
                    .unwrap_or_else(|| "unknown".into())
            ));
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                "panel_unavailable",
                Some(refusal),
            )
            .await?;
            return Ok(RoundZeroSelection::Stopped(false));
        }
        if refuse_unmeetable_width {
            match ports
                .store()
                .record_panel_selection_in_phase(
                    snapshot.consult.phase,
                    snapshot.consult.phase_epoch,
                    &panel,
                    now_ms(),
                )
                .map_err(|error| ManagerOpError::store(error))?
            {
                FenceOutcome::Applied(true) => {}
                FenceOutcome::Applied(false) | FenceOutcome::Lost => {
                    return Ok(RoundZeroSelection::Stopped(false))
                }
            }
            if snapshot.consult.kind == ConsultKind::Spec {
                if self.park_spec_seating_shortfall(
                    ports.as_ref(),
                    snapshot,
                    requested_panel_size,
                    panel_slots.iter().flatten().count(),
                    selection_shortfall.as_ref(),
                    now_ms(),
                )? {
                    return Ok(RoundZeroSelection::Stopped(false));
                }
                return Ok(RoundZeroSelection::Stopped(
                    self.enter_fanout_with_panel(ports.clone(), snapshot, panel)
                        .await?,
                ));
            }
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                "panel_diversity_unmeetable",
                selection_shortfall,
            )
            .await?;
            return Ok(RoundZeroSelection::Stopped(false));
        }
        // The included files must fit every seat just selected, whole. Refusing here
        // happens before any seat is sent anything (and, when the panel is selected
        // ahead of the gather, before the gatherer runs). The files the prompt only
        // mentions are then placed within what the seats leave; a consult that
        // gathers has usually placed them already, which makes this a no-op.
        let seated_ceiling = seated_panel_package_ceiling(&panel_slots);
        if self
            .refuse_named_files_over_ceiling(ports.clone(), snapshot, seated_ceiling.clone())
            .await?
        {
            return Ok(RoundZeroSelection::Stopped(false));
        }
        self.place_deferred_named_paths(ports.as_ref(), snapshot, seated_ceiling.as_ref())
            .await?;
        Ok(RoundZeroSelection::Fresh(panel))
    }

    pub async fn refuse_package_seating(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        shortfall: Option<&Value>,
        requested: usize,
        seated: usize,
    ) -> Result<bool, ManagerOpError> {
        let Some(shortfall) = shortfall.filter(|value| value["code"] == "package_unmeetable")
        else {
            return Ok(false);
        };
        // Routing may lose an optional seat without invalidating the independent
        // reviewers it did seat. Judge breadth, not the shortfall's spelling.
        if snapshot.consult.kind == ConsultKind::Spec && seated >= requested.min(2) {
            return Ok(false);
        }
        let reason = self.package_size_refusal(ports.as_ref(), snapshot, shortfall)?;
        if snapshot.consult.kind == ConsultKind::Spec {
            let phase = CampaignPhase::parse(snapshot.consult.phase.token())
                .ok_or_else(|| ManagerOpError::corrupt("unknown campaign seating phase"))?;
            self.fail_spec_consult(ports.as_ref(), snapshot, phase, &reason)
                .await?;
        } else {
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                &reason,
                Some(shortfall.clone()),
            )
            .await?;
        }
        Ok(true)
    }

    pub fn package_size_refusal(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        shortfall: &Value,
    ) -> Result<String, ManagerOpError> {
        if snapshot.consult.kind == ConsultKind::Spec {
            return Ok(crate::consult::panel_seating::spec_package_refusal_text(
                shortfall,
            ));
        }
        let detail = package_shortfall_reason(shortfall);
        let mut files = recorded_named_files(&snapshot.consult)?;
        for record in ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(ManagerOpError::store)?
        {
            if record.kind == "include" {
                if let EvidencePayload::Include(include) = evidence_record_to_unit(&record)
                    .map_err(ManagerOpError::corrupt)?
                    .payload
                {
                    if !files.iter().any(|(path, _)| path == &include.path) {
                        files.push((include.path, include.placed_bytes.unwrap_or(include.bytes)));
                    }
                }
            }
        }
        let listed = files
            .iter()
            .map(|(path, bytes)| (path.as_str(), *bytes))
            .collect::<Vec<_>>();
        Ok(publish_size_refusal_list(
            &format!(
                "{detail}. Use evidence.include line ranges (path:start-end) or fewer files. {}",
                size_refusal_listing(&listed)
            ),
            &snapshot.consult.caller_directory,
        ))
    }

    /// Refuse the consult when the files its caller passed in `evidence.include`
    /// cannot fit `ceiling` whole. Returns true when the consult was refused. A
    /// consult without included files, or without a known ceiling, is never refused
    /// here; files the prompt only mentions never count.
    pub async fn refuse_named_files_over_ceiling(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        ceiling: Option<prefrontal_core::consult::PackageCeiling>,
    ) -> Result<bool, ManagerOpError> {
        let Some(ceiling) = ceiling else {
            return Ok(false);
        };
        let files = recorded_named_files(&snapshot.consult)?;
        let tokens = files.iter().fold(0usize, |total, (_, bytes)| {
            total.saturating_add(crate::consult::named_paths::estimated_tokens(*bytes) as usize)
        });
        if tokens <= ceiling.tokens {
            return Ok(false);
        }
        let listed = files
            .iter()
            .map(|(path, bytes)| (path.as_str(), *bytes))
            .collect::<Vec<_>>();
        let reason = publish_size_refusal_list(
            &format!(
                "named_files_exceed_panel_context: {}",
                named_files_over_ceiling_message(&listed, &ceiling)
            ),
            &snapshot.consult.caller_directory,
        );
        if snapshot.consult.kind == ConsultKind::Spec {
            let phase = CampaignPhase::parse(snapshot.consult.phase.token()).ok_or_else(|| {
                ManagerOpError::corrupt("spec consult has an unknown campaign phase")
            })?;
            self.fail_spec_consult(ports.as_ref(), snapshot, phase, &reason)
                .await?;
        } else {
            self.terminalize_consult(ports.clone(), snapshot, ConsultPhase::Failed, &reason, None)
                .await?;
        }
        Ok(true)
    }

    /// The package ceiling of the panel this consult has selected, across every
    /// recorded panel row (a replacement seat reads the same package as the seat it
    /// replaced); `None` before any panel is selected.
    pub fn frozen_panel_package_ceiling(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Option<prefrontal_core::consult::PackageCeiling>, ManagerOpError> {
        let rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?;
        self.frozen_panel_package_ceiling_for_rounds(&rounds)
    }

    fn frozen_panel_package_ceiling_for_rounds(
        &self,
        rounds: &[PanelRoundRecord],
    ) -> Result<Option<prefrontal_core::consult::PackageCeiling>, ManagerOpError> {
        let mut ceilings = Vec::new();
        for round in rounds {
            let members: Vec<Option<PanelMember>> = serde_json::from_str(&round.panel_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            for mut member in members.into_iter().flatten() {
                if member.prompt_params.get("routing_answer").is_none() {
                    if let Some(fact) = self
                        .ctx
                        .route_cooldown_recorder
                        .cached_budget_fact(&member.route_key)
                    {
                        member.context_window = fact.context_window;
                        member.max_output_tokens = fact.max_output_tokens;
                    }
                }
                ceilings.push(crate::consult::budget::member(&member));
            }
        }
        Ok(ceilings.into_iter().min_by(|left, right| {
            left.tokens
                .cmp(&right.tokens)
                .then_with(|| left.route_key.cmp(&right.route_key))
        }))
    }

    /// Measure the whole rendered package exactly as the gather budget does, while
    /// retaining the conservative include-file estimate used by intake checks.
    pub async fn consult_seating_package_tokens(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<usize, ManagerOpError> {
        let includes = recorded_include_token_estimate(&snapshot.consult)?;
        let records = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(ManagerOpError::store)?;
        if records.is_empty() {
            return Ok(includes);
        }
        let units = records
            .iter()
            .map(evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()
            .map_err(ManagerOpError::corrupt)?;
        let root = self.evidence_read_root(ports, &snapshot.consult).await?;
        Ok(
            includes.max(estimate_tokens(&render_consult_evidence_package(
                &snapshot.consult,
                &units,
                &root,
            ))),
        )
    }

    pub async fn package_seating_diagnostics(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        members: &[Option<PanelMember>],
        routing_tokens: usize,
    ) -> Result<Value, ManagerOpError> {
        let records = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(ManagerOpError::store)?;
        let units = records
            .iter()
            .map(evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()
            .map_err(ManagerOpError::corrupt)?;
        let root = self.evidence_read_root(ports, &snapshot.consult).await?;
        let rendered = render_consult_evidence_package(&snapshot.consult, &units, &root);
        let includes = units
            .iter()
            .filter(|unit| matches!(unit.payload, EvidencePayload::Include(_)))
            .cloned()
            .collect::<Vec<_>>();
        let gathered = units
            .iter()
            .filter(|unit| !matches!(unit.payload, EvidencePayload::Include(_)))
            .cloned()
            .collect::<Vec<_>>();
        let mut include_text = String::new();
        let mut gathered_text = String::new();
        for unit in &units {
            match &unit.payload {
                EvidencePayload::Include(value) => include_text.push_str(&value.text),
                EvidencePayload::Snippet(value) => gathered_text.push_str(&value.text),
                EvidencePayload::Signature(value) => gathered_text.push_str(&value.text),
                _ => {}
            }
        }
        let evidence_scaffolding = rendered
            .len()
            .saturating_sub(include_text.len() + gathered_text.len());
        let size =
            |text: String| json!({"bytes":text.len(),"estimatedTokens":estimate_tokens(&text)});
        let budgets = members.iter().flatten().map(|member| {
            let ceiling = crate::consult::budget::member(member);
            json!({"model":member.route_key,"decisionId":member.prompt_params["decision_id"],"contextWindow":ceiling.context_window,"contextWindowKnown":ceiling.context_window_known,"packageBudgetTokens":ceiling.tokens})
        }).collect::<Vec<_>>();
        Ok(json!({
            "routingPackageTokens":routing_tokens,
            "renderedEvidence":size(rendered),
            "includesRenderedSeparately":size(render_consult_evidence_package(&snapshot.consult, &includes, &root)),
            "gatheredRenderedSeparately":size(render_consult_evidence_package(&snapshot.consult, &gathered, &root)),
            "includeIntakeTokens":recorded_include_token_estimate(&snapshot.consult)?,
            "includeText":size(include_text),
            "gatheredSourceText":size(gathered_text),
            "evidenceScaffoldingAndOtherPayloadBytes":evidence_scaffolding,
            "spec":self.spec_seating_components(ports, snapshot)?,
            "selectedSeatBudgets":budgets,
            "missingSeatBudgets":null,
            "includeReductionAdvised":false,
        }))
    }

    /// Gather and intake share routing's read-only capacity estimate.
    pub async fn probe_package_ceiling(
        &self,
        input: RouteSelectPanelInput,
    ) -> Result<prefrontal_base::routing_cooldown::RouteSelectPanelResult, ManagerOpError> {
        self.ctx
            .route_cooldown_recorder
            .estimate_panel(input)
            .await
            .map_err(ManagerOpError::executor)
    }

    /// Gather uses a frozen panel's ceiling first, otherwise the consult's first
    /// estimate for its class. Real fanout still selects and validates its own seats.
    pub async fn consult_package_ceiling(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Option<prefrontal_core::consult::PackageCeiling>, ManagerOpError> {
        if let Some(ceiling) = self.frozen_panel_package_ceiling(ports, snapshot)? {
            return Ok(Some(ceiling));
        }
        // A campaign has no panel before fanout, so gather uses a synthetic ceiling.
        let Ok(executed) = executed_plan(snapshot)
            .map_err(|_| ())
            .and_then(|plan| Ok(plan))
        else {
            return Ok(Some(crate::consult::budget::seat(
                "unresolved roster",
                None,
                None,
            )));
        };
        let class = normalized_panel_class(&executed.class);
        // Re-read the envelope: the caller may hold a snapshot from before another
        // gather preparation persisted the estimate.
        let consult = ports
            .store()
            .get_consult(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("capacity estimate consult disappeared"))?;
        let cached = stored_package_ceiling_estimates(&consult.prompt_json)?.remove(class);
        let (mut input, requested) = self.round_zero_select_input(snapshot, &executed)?;
        let estimate = if let Some(cached) = cached {
            cached
        } else {
            let tokens = self.consult_seating_package_tokens(ports, snapshot).await?;
            input.package_tokens = Some(tokens);
            let selection = self.probe_package_ceiling(input).await?;
            // Temporarily unavailable seats do not establish a reusable ceiling.
            if let Some(error) = panel_model_wait_error(selection.shortfall.as_ref()) {
                let required = if snapshot.consult.kind == ConsultKind::Spec {
                    requested.min(2)
                } else {
                    minimum_surviving_breadth(requested)
                };
                if selection.members.len() < required {
                    return Err(ManagerOpError::executor(error));
                }
                return Ok(package_ceiling_estimate(class, &selection)?.ceiling);
            }
            let mut estimate = package_ceiling_estimate(class, &selection)?;
            if snapshot.consult.kind == ConsultKind::Spec
                && selection.members.len() < requested.min(2)
            {
                if let Some(shortfall) = estimate
                    .shortfall
                    .as_mut()
                    .filter(|value| value["code"] == "package_unmeetable")
                {
                    shortfall["requested"] = json!(requested);
                    shortfall["seated"] = json!(selection.members.len());
                    let members = selection
                        .members
                        .iter()
                        .cloned()
                        .map(Some)
                        .collect::<Vec<_>>();
                    shortfall["packageDiagnostics"] = self
                        .package_seating_diagnostics(ports, snapshot, &members, tokens)
                        .await?;
                }
            }
            ports
                .store()
                .record_package_ceiling_estimate(&snapshot.consult.consult_id, &estimate, now_ms())
                .map_err(ManagerOpError::store)?
        };
        if let Some(shortfall) = estimate
            .shortfall
            .as_ref()
            .filter(|value| value["code"] == "package_unmeetable")
        {
            if snapshot.consult.kind != ConsultKind::Spec
                || estimate.seated_members < requested.min(2)
            {
                return Err(evidence_intake_error(
                    "evidence_include_exceeds_budget",
                    self.package_size_refusal(ports, snapshot, shortfall)?,
                ));
            }
        }
        Ok(estimate.ceiling)
    }

    pub async fn enter_fanout_with_panel(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        panel: PanelRoundInput,
    ) -> Result<bool, ManagerOpError> {
        // Gather can add evidence after the seats were frozen. Recheck the final
        // package before opening a round, including replay after a restart.
        let members: Vec<Option<PanelMember>> = serde_json::from_str(&panel.panel_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        if let Some(ceiling) = seated_panel_package_ceiling(&members) {
            // All source text is already in durable evidence units. Measuring it
            // needs no checkout materialization or asynchronous routing work.
            let records = ports
                .store()
                .list_consult_evidence(&snapshot.consult.consult_id, None)
                .map_err(ManagerOpError::store)?;
            let units = records
                .iter()
                .map(evidence_record_to_unit)
                .collect::<Result<Vec<_>, _>>()
                .map_err(ManagerOpError::corrupt)?;
            let tokens = recorded_include_token_estimate(&snapshot.consult)?.max(estimate_tokens(
                &render_consult_evidence_package(
                    &snapshot.consult,
                    &units,
                    Path::new(&snapshot.consult.repository_root()),
                ),
            ));
            if tokens > ceiling.tokens {
                if snapshot.consult.kind != ConsultKind::Spec {
                    let executed = executed_plan(snapshot)?;
                    let (mut input, requested) =
                        self.round_zero_select_input(snapshot, &executed)?;
                    input.package_tokens = Some(tokens);
                    let selection = self
                        .ctx
                        .route_cooldown_recorder
                        .select_panel(input)
                        .await
                        .map_err(ManagerOpError::executor)?;
                    let shortfall = selection.shortfall.filter(|value| value["code"] == "package_unmeetable")
                        .unwrap_or_else(|| json!({"code":"package_unmeetable","detail":format!("package {tokens} tokens exceeds the frozen panel ceiling {} tokens; evidence was not truncated", ceiling.tokens)}));
                    self.refuse_package_seating(
                        ports.clone(),
                        snapshot,
                        Some(&shortfall),
                        requested,
                        0,
                    )
                    .await?;
                    return Ok(false);
                }
                let shortfall = json!({
                    "code":"frozen_panel_package_exceeded",
                    "packageDiagnostics":self.package_seating_diagnostics(ports.as_ref(), snapshot, &members, tokens).await?,
                    "limitingFrozenBudget":ceiling,
                });
                let reason = self.package_size_refusal(ports.as_ref(), snapshot, &shortfall)?;
                if snapshot.consult.kind == ConsultKind::Spec {
                    let phase = CampaignPhase::parse(snapshot.consult.phase.token())
                        .ok_or_else(|| ManagerOpError::corrupt("unknown frozen package phase"))?;
                    self.fail_spec_consult(ports.as_ref(), snapshot, phase, &reason)
                        .await?;
                } else {
                    self.terminalize_consult(
                        ports.clone(),
                        snapshot,
                        ConsultPhase::Failed,
                        &reason,
                        Some(shortfall),
                    )
                    .await?;
                }
                return Ok(false);
            }
        }
        if snapshot.consult.kind == ConsultKind::Spec {
            let campaign =
                self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
            let expected_phase =
                CampaignPhase::parse(snapshot.consult.phase.token()).ok_or_else(|| {
                    ManagerOpError::corrupt("spec consult has an unknown campaign phase")
                })?;
            let entered = ports.store().open_spec_round(&OpenSpecRoundInput {
                campaign_id: snapshot.consult.consult_id.clone(),
                expected_generation: campaign.lease_generation,
                expected_phase_epoch: snapshot.consult.phase_epoch,
                expected_phase,
                round: campaign.spec_rounds_used,
                panel,
                now: now_ms(),
            })?;
            return Ok(matches!(entered, MutationOutcome::Applied));
        }
        let entered = ports
            .store()
            .enter_fanout(
                ConsultPhase::parse(snapshot.consult.phase.token())
                    .ok_or_else(|| ManagerOpError::corrupt("verdict consult has campaign phase"))?,
                snapshot.consult.phase_epoch,
                &panel,
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error))?;
        Ok(matches!(entered, ConsultCasOutcome::Applied { .. }))
    }

    /// Admit stored spares in their recorded order. Each candidate is separate
    /// admission work and gets one no-fallback select, never a probe followed by
    /// a second select of the same candidate. If no spare is admitted, retain
    /// the earliest capacity refusal rather than dropping the seat.
    pub async fn first_uncooled_runner_up(
        &self,
        consult: &prefrontal_core::consult::ConsultRecord,
        slot: usize,
        runner_up: &[PanelMember],
        admit: impl Fn(&PanelMember) -> bool,
    ) -> Result<Option<PanelMember>, String> {
        if super::spend_recovery::cost(consult, now_ms()).is_some() {
            // These spares were selected before the review had a cost restriction.
            return Ok(None);
        }
        let (Ok(available_models), Ok(exclude_route_keys), Ok(subscription_keys)) = (
            serde_json::from_str::<Vec<String>>(&consult.available_models_json),
            serde_json::from_str::<Vec<String>>(&consult.exclude_route_keys_json),
            serde_json::from_str::<Vec<String>>(&consult.subscription_keys_json),
        ) else {
            return Ok(None);
        };
        let mut refusals = Vec::new();
        for candidate in runner_up.iter().filter(|candidate| admit(candidate)) {
            let mut pin = json!({"model": candidate.route_key});
            if let Some(variant) = candidate.prompt_params.get("variant") {
                pin["variant"] = variant.clone();
            }
            let selection = self
                .ctx
                .route_cooldown_recorder
                .select_route_pin_only(RouteSelectInput {
                    cost: None,
                    project_root: Some(consult.caller_directory.clone()),
                    tier_consumer: None,
                    service_tier: None,
                    target_agent: "oracle".into(),
                    consumer: Some(prefrontal_core::module_name!(".athena").into()),
                    executor: Some(WorkerSubstrate::Broca),
                    workload: Some("athena".into()),
                    completion: Some(CompletionKind::SubmitTool),
                    pin: Some(pin),
                    pin_origin: None,
                    pin_fallback: None,
                    requirements: json!({"iq": 0, "eq": 0}),
                    available_models: available_models.clone(),
                    substrate: Some(WorkerSubstrate::Broca),
                    exclude_route_keys: exclude_route_keys.clone(),
                    required_capabilities: None,
                    subscription_keys: subscription_keys.clone(),
                    prefer_prompt_cache: false,
                    task_id: Some(format!("{}#seat{slot}", consult.consult_id)),
                    task_ref: Some(consult.consult_id.clone()),
                    parent_session_id: consult.caller_session.clone(),
                    send_id: None,
                    concurrency_slots: None,
                })
                .await;
            match selection {
                Ok(prefrontal_base::routing_cooldown::PinOnlySelection::Admitted(selection)) => {
                    if selection.selected.route_key != candidate.route_key {
                        continue;
                    }
                    match selection.selected.broca_runner() {
                        Ok(_) => {
                            let mut member = candidate.clone();
                            member.prompt_params = selection.selected.prompt_params;
                            // Unlike an original panel seat, a promoted spare has
                            // its own admission decision to settle with its outcome.
                            member.prompt_params["replacementDecisionID"] =
                                json!(selection.decision_id);
                            member.prompt_params
                                [prefrontal_base::routing_cooldown::DecisionSurface::RECORD_KEY] =
                                json!(selection.decision_surface);
                            return Ok(Some(member));
                        }
                        Err(error) => eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: runner-up {}: {error}",
                            candidate.route_key
                        ),
                    }
                }
                Ok(prefrontal_base::routing_cooldown::PinOnlySelection::Rejected(cause)) => {
                    if let Some(reset) = cause.until_ms.filter(|_| cause.cause == CONCURRENCY_FULL)
                    {
                        use cortexkit_role_routing::errors::{Refusal, RefusalCode};
                        refusals.push(prefrontal_base::routing_cooldown::v1_select_refusal_error(
                            &Refusal::with(
                                RefusalCode::NoRoute,
                                "Every account that serves this runner-up model is at its concurrency limit until reset_at_ms.",
                                &json!({"reason": CONCURRENCY_FULL, "reset_at_ms": reset}),
                            ),
                        ));
                    }
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: runner-up {} rejected by routing: {cause}",
                        candidate.route_key
                    );
                }
                Err(error) if concurrency_full_error_reset(&error).is_some() => {
                    refusals.push(error)
                }
                Err(error) if is_routing_outage(&error) => return Err(error),
                Err(error) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: runner-up {} admission failed: {error}",
                    candidate.route_key
                ),
            }
        }
        finish_reseat(Ok(None), refusals)
    }

    /// Permanent provider failures cannot be healed by resending a frozen pin.
    /// Before the following round sends that slot, ask automatic routing for a
    /// replacement using the campaign's IQ floor, exclusions and surviving families.
    pub async fn reconcile_member_seating(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        panel_rounds: Option<&[PanelRoundRecord]>,
    ) -> Result<Option<ConsultSnapshot>, ManagerOpError> {
        let previous = snapshot
            .panel_round
            .as_ref()
            .ok_or_else(|| ManagerOpError::corrupt("fanout has no panel"))?;
        let mut panel =
            crate::consult::panel_seating::input(&snapshot.consult.consult_id, previous);
        let mut members: Vec<Option<PanelMember>> = serde_json::from_str(&panel.panel_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let round = panel.round;
        for attempt in snapshot
            .attempts
            .iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Fanout && attempt.round <= round)
            // A seat whose model is only asked again hasn't lost that model.
            .filter(|attempt| {
                review_reseat::ask_again_at(snapshot.attempts.iter(), attempt).is_none()
            })
        {
            crate::consult::panel_seating::record_death(&mut panel, attempt)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        }
        // A same-round runner-up is durable in its attempt metadata even if the
        // process stopped before the next drive updated the visible panel.
        for (slot, member) in members.iter_mut().enumerate() {
            let attempts = snapshot
                .attempts
                .iter()
                .filter(|attempt| {
                    attempt.phase == ConsultPhase::Fanout
                        && attempt.round == round
                        && member_slot(&attempt.subject_key) == Some(slot)
                })
                .collect::<Vec<_>>();
            if let Some(replacement) = leaf_slot_attempt(&attempts)
                .and_then(|attempt| attempt.registry_context_json.as_deref())
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .filter(|meta| meta["replaces_subject"].is_string())
                .and_then(|meta| serde_json::from_value::<PanelMember>(meta["member"].clone()).ok())
            {
                *member = Some(replacement);
            }
        }
        let executed = executed_plan(snapshot).ok();
        let class = executed
            .as_ref()
            .and_then(|plan| ConsultClass::parse_alias(&plan.class))
            .unwrap_or(ConsultClass::Evaluate);
        let replace = panel.round > 0
            && (snapshot.consult.kind == ConsultKind::Spec
                || matches!(class, ConsultClass::Audit | ConsultClass::Diagnose)
                || (executed.is_some() && {
                    let round_zero =
                        panel_rounds.and_then(|rows| rows.iter().find(|row| row.round == 0));
                    frozen_panel_of_one(snapshot, round_zero)?
                }));
        if replace {
            for slot in 0..members.len() {
                let Some(member) = members[slot].clone() else {
                    continue;
                };
                if snapshot.attempts.iter().any(|attempt| {
                    attempt.phase == ConsultPhase::Fanout
                        && attempt.round == panel.round
                        && member_slot(&attempt.subject_key) == Some(slot)
                }) {
                    continue;
                }
                let last = snapshot
                    .attempts
                    .iter()
                    .filter(|attempt| {
                        attempt.phase == ConsultPhase::Fanout
                            && attempt.round == panel.round - 1
                            && member_slot(&attempt.subject_key) == Some(slot)
                    })
                    .max_by_key(|attempt| (attempt.created_at, attempt.attempt_n));
                let Some(last) = last.filter(|attempt| {
                    matches!(
                        attempt.state,
                        LlmAttemptState::Failed | LlmAttemptState::Dead
                    ) && attempt.subject_key == format!("slot{slot}:{}", member.route_key)
                        && crate::consult::panel_seating::permanent_member_failure(attempt)
                }) else {
                    continue;
                };
                if crate::consult::panel_seating::host_refused(last) {
                    members[slot] = None;
                    continue;
                }
                let families = members
                    .iter()
                    .enumerate()
                    .filter(|(other, _)| *other != slot)
                    .filter_map(|(_, member)| member.as_ref()?.family.clone())
                    .collect::<BTreeSet<_>>();
                let (spare, detail, decision_id) = self
                    .select_member_replacement(
                        ports,
                        snapshot,
                        &panel,
                        slot,
                        &members,
                        &families,
                        panel_rounds,
                        &[],
                    )
                    .await?;
                if let Some(mut spare) = spare {
                    spare.temperature = member.temperature;
                    // Routing can keep the dead member's own route: that is the same seat, not a
                    // replacement, and must not make its next attempt replace its own subject.
                    if spare.route_key != member.route_key {
                        let mut meta = panel
                            .selection_meta_json
                            .as_deref()
                            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                            .unwrap_or_else(|| json!({}));
                        if !meta["replacements"].is_array() {
                            meta["replacements"] = json!([]);
                        }
                        meta["replacements"].as_array_mut().unwrap().push(json!({"slot":slot, "replacedRouteKey":member.route_key,
                            "replacementRouteKey":spare.route_key, "reason":format!("member_died: {}", last.error_json.as_deref().and_then(|raw| serde_json::from_str::<Value>(raw).ok()).and_then(|e| e["code"].as_str().map(str::to_string)).unwrap_or_else(|| last.state.token().to_string())), "decisionId":decision_id}));
                        panel.selection_meta_json = Some(meta.to_string());
                    }
                    members[slot] = Some(spare);
                } else {
                    members[slot] = None;
                    crate::consult::panel_seating::add_cause(&mut panel, json!({"model":member.route_key,"slot":format!("slot{slot}"),"reason":"no_replacement_available","detail":detail,"round":snapshot.consult.round}))
                        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
                }
            }
        }
        panel.panel_json = serde_json::to_string(&members)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        crate::consult::panel_record::keep_in_round(&mut panel, &snapshot.attempts)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        crate::consult::panel_seating::count_seated(&mut panel, members.iter().flatten().count())
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        self.freeze_member_seating(ports, snapshot, panel)
    }

    /// Choose the stored spare that takes `slot`'s seat for the next round after
    /// its member died. The seat takes the first admissible round-0 spare of its
    /// own phase whose route is unused and whose family is not seated. Routing
    /// admits that exact route again to obtain its launch target, without choosing
    /// a substitute. Returns the spare, the shortfall reason, and its decision.
    /// `replacements` are the members already seated since `snapshot` was read.
    #[allow(clippy::too_many_arguments)]
    pub async fn select_member_replacement(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        panel: &PanelRoundInput,
        slot: usize,
        members: &[Option<PanelMember>],
        families: &BTreeSet<String>,
        panel_rounds: Option<&[PanelRoundRecord]>,
        replacements: &[PanelMember],
    ) -> Result<(Option<PanelMember>, String, String), ManagerOpError> {
        let cost = super::spend_recovery::cost(&snapshot.consult, ports.recovery_clock().now_ms());
        if cost.is_some() {
            let mut used = consult_used_routes(snapshot, panel_rounds.unwrap_or_default());
            used.extend(
                members
                    .iter()
                    .flatten()
                    .map(|member| member.route_key.clone()),
            );
            if let Some(spare) = self.restricted_spare(&snapshot.consult, &used, families) {
                let decision = spare.prompt_params["replacementDecisionID"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                return Ok((Some(spare), String::new(), decision));
            }
        }
        let public_seat = members
            .get(slot)
            .and_then(Option::as_ref)
            .and_then(|previous| {
                let record = crate::consult::panel_record::current(
                    panel.selection_meta_json.as_deref(),
                    previous,
                    members,
                    &snapshot.attempts,
                    replacements,
                )?;
                Some((previous, record))
            });
        if let Some((previous, record)) = public_seat {
            if cost.is_some() && record["request"]["cost"] != "nothing_extra" {
                return Ok((None, "no restricted spare available".into(), String::new()));
            }
            let exclude = members
                .iter()
                .flatten()
                .map(|member| member.route_key.clone())
                .collect();
            let replacement = match self
                .ctx
                .route_cooldown_recorder
                .replace_panel(
                    record,
                    previous.prompt_params["panel_slot"]
                        .as_u64()
                        .unwrap_or(slot as u64),
                    exclude,
                    cost,
                )
                .await
            {
                Ok((Some(mut member), record)) => {
                    if record["request"]["cost"] == "nothing_extra" {
                        member.prompt_params[super::spend_recovery::RESTRICTED_SEAT] = json!(true);
                    }
                    let decision = member.prompt_params["decision_id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    (Some(member), String::new(), decision)
                }
                Ok((None, record)) => {
                    if let Some(error) = replacement_capacity_error(&record) {
                        return Err(ManagerOpError::executor(error));
                    }
                    if record["dropped"] == true {
                        (
                            None,
                            "excluded provider has no replacement".into(),
                            String::new(),
                        )
                    } else {
                        (
                            Some(previous.clone()),
                            String::new(),
                            previous.prompt_params["decision_id"]
                                .as_str()
                                .unwrap_or_default()
                                .to_owned(),
                        )
                    }
                }
                Err(error)
                    if terminal_select_request_refusal(&error).is_some()
                        || selection_wait_error(&error)
                        || concurrency_full_error_reset(&error).is_some() =>
                {
                    return Err(ManagerOpError::executor(error));
                }
                Err(error) => (
                    Some(previous.clone()),
                    error,
                    previous.prompt_params["decision_id"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned(),
                ),
            };
            return Ok(replacement);
        }
        if cost.is_some() {
            return Ok((None, "no restricted spare available".into(), String::new()));
        }
        let phase = seat_phase(panel.selection_meta_json.as_deref(), slot);
        let spares = match phase_spares(&panel.runner_up_json, phase) {
            Ok(spares) => spares,
            Err(error) => return Ok((None, error, String::new())),
        };
        let loaded_rounds;
        let panel_rounds = match panel_rounds {
            Some(rounds) => rounds,
            None => {
                loaded_rounds = match ports
                    .store()
                    .list_panel_rounds(&snapshot.consult.consult_id)
                {
                    Ok(rounds) => rounds,
                    Err(error) => return Ok((None, error.to_string(), String::new())),
                };
                &loaded_rounds
            }
        };
        let mut used = consult_used_routes(snapshot, panel_rounds);
        for member in members.iter().flatten() {
            used.extend(capacity_from_route_key(&member.route_key));
            used.insert(member.route_key.clone());
        }
        let spare = self
            .first_uncooled_runner_up(&snapshot.consult, slot, &spares, |candidate| {
                spare_may_fill_seat(candidate, &used, families)
            })
            .await
            .map_err(ManagerOpError::executor)?;
        let detail = format!(
            "no unused, uncooled {} spare outside the seated families remains",
            panel_phase_label(phase)
        );
        let decision_id = spare
            .as_ref()
            .and_then(|member| member.prompt_params["replacementDecisionID"].as_str())
            .unwrap_or(&panel.admission_snapshot_ref)
            .to_string();
        Ok((spare, detail, decision_id))
    }

    pub fn freeze_member_seating(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        panel: PanelRoundInput,
    ) -> Result<Option<ConsultSnapshot>, ManagerOpError> {
        let previous = snapshot
            .panel_round
            .as_ref()
            .ok_or_else(|| ManagerOpError::corrupt("fanout has no panel"))?;
        if panel.panel_json != previous.panel_json
            || panel.shortfall_json != previous.shortfall_json
            || panel.selection_meta_json != previous.selection_meta_json
        {
            if matches!(
                ports
                    .store()
                    .revise_panel_seating(snapshot.consult.phase_epoch, previous, &panel)
                    .map_err(ManagerOpError::store)?,
                FenceOutcome::Lost
            ) {
                return Ok(None);
            }
        }
        let mut updated = snapshot.clone();
        let row = updated.panel_round.as_mut().unwrap();
        row.panel_json = panel.panel_json;
        row.shortfall_json = panel.shortfall_json;
        row.selection_meta_json = panel.selection_meta_json;
        Ok(Some(updated))
    }

    pub async fn panel_runner_supports_submit(&self, member: &PanelMember) -> bool {
        let placement =
            prefrontal_core::manager::substrate::WorkerPlacement::from_model(&member.prompt_params)
                .unwrap_or_default();
        match self
            .work
            .llm_runner_consumer_for_placement(&placement)
            .await
        {
            Ok(consumer) => consumer.submit_tool_advertised().await,
            Err(_) => false,
        }
    }

    pub async fn prepare_member_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        slot: usize,
        member: &PanelMember,
        replaces_subject: Option<&str>,
        attempt_n: i64,
        submit_tool: bool,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        let panel_rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        self.prepare_member_attempt_in_visit(
            ports,
            &mut SeatPreparation::new(snapshot, &panel_rounds),
            slot,
            member,
            replaces_subject,
            attempt_n,
            submit_tool,
        )
        .await
    }

    pub(crate) async fn prepare_member_attempt_in_visit(
        &self,
        ports: Arc<dyn CampaignPorts>,
        preparation: &mut SeatPreparation<'_>,
        slot: usize,
        member: &PanelMember,
        replaces_subject: Option<&str>,
        attempt_n: i64,
        submit_tool: bool,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        let mut spend_member;
        let routed_restricted = preparation
            .panel_record(member, &[])
            .is_some_and(|record| record["request"]["cost"] == "nothing_extra");
        let refuse = self
            .consult_spend_option(
                routed_restricted || !member.prompt_params["panel_id"].is_string(),
                &member.prompt_params,
            )
            .await
            .is_some();
        let member = if refuse
            || routed_restricted
            || member
                .prompt_params
                .get(super::spend_recovery::REFUSE_SPEND)
                .is_some()
        {
            spend_member = member.clone();
            if refuse {
                spend_member.prompt_params[super::spend_recovery::REFUSE_SPEND] = json!(true);
            } else if let Some(params) = spend_member.prompt_params.as_object_mut() {
                params.remove(super::spend_recovery::REFUSE_SPEND);
            }
            if routed_restricted {
                spend_member.prompt_params[super::spend_recovery::RESTRICTED_SEAT] = json!(true);
            }
            &spend_member
        } else {
            member
        };
        if member.prompt_params.get(PANEL_REPLACEMENT).is_some() {
            preparation.replacements.push(member.clone());
        }
        let snapshot = preparation.snapshot;
        let panel_round = snapshot
            .panel_round
            .as_ref()
            .ok_or_else(|| ManagerOpError::corrupt("fanout phase has no panel round"))?;
        let panel_rounds = preparation.panel_rounds;
        let view = preparation.prompt_inputs(ports.as_ref(), panel_round)?;
        let evidence = &view.evidence;
        let picture_seat = view.has_pictures && self.panel_runner_supports_pictures(member).await;
        let previous_watermark = view.previous_watermark;
        let current_watermark = usize::try_from(panel_round.evidence_watermark).unwrap_or(0);
        let repository_root = snapshot.consult.repository_root();
        let root = Path::new(&repository_root);
        let drift = view
            .evidence_drift
            .context(&snapshot.consult, &repository_root, evidence);
        let campaign = view.campaign.as_ref();
        // A spec campaign sends the evidence package but not the separate digest
        // of corrections and follow-up notes. Do not fetch the latest evidence
        // or request history to build those notes for spec campaigns.
        let mut request_notes = Vec::new();
        let mut notes_ceiling = None;
        if campaign.is_none() && snapshot.consult.evidence_ref.is_some() {
            let max_tokens = self
                .frozen_panel_package_ceiling_for_rounds(panel_rounds)?
                .map(|ceiling| ceiling.tokens);
            let remaining = match max_tokens {
                Some(tokens) => self.remaining_consult_package_budget_at_ceiling(
                    ports.as_ref(),
                    snapshot,
                    root,
                    tokens,
                )?,
                None => usize::MAX,
            };
            notes_ceiling = Some(max_tokens.unwrap_or(usize::MAX));
            let effective = snippet_token_ceiling(remaining, None).min(remaining);
            request_notes.push(
                crate::consult::pinned_follow_up::capabilities(effective.saturating_mul(3))
                    .to_string(),
            );
            request_notes.extend(
                self.follow_up_outcomes_with_last_round(
                    ports.as_ref(),
                    snapshot,
                    Some(view.last_round),
                )?
                .iter()
                .map(|outcome| json!({"followUpOutcome":outcome}).to_string()),
            );
        }
        if campaign.is_none() && snapshot.consult.round > 0 {
            let prior_round = snapshot.consult.round - 1;
            let mut notes = Vec::new();
            if let Some(merge) = ports
                .store()
                .get_merge_round(&snapshot.consult.consult_id, prior_round)
                .map_err(|error| ManagerOpError::store(error))?
            {
                if let Ok(budget) = serde_json::from_str::<Value>(&merge.budget_json) {
                    notes.extend(request_rejection_notes(&budget));
                }
            }
            notes.extend(
                ports
                    .store()
                    .list_request_executions(&snapshot.consult.consult_id, prior_round)
                    .map_err(|error| ManagerOpError::store(error))?
                    .into_iter()
                    .filter_map(|request| {
                        request.error_json.map(|error| {
                            json!({
                                "request_key": request.request_key,
                                "error": serde_json::from_str::<Value>(&error)
                                    .unwrap_or(Value::String(error)),
                            })
                            .to_string()
                        })
                    }),
            );
            request_notes.extend(notes);
        }
        let notes_ceiling = match notes_ceiling {
            Some(tokens) => tokens,
            None if request_notes.is_empty() => usize::MAX,
            None => self
                .frozen_panel_package_ceiling_for_rounds(panel_rounds)?
                .map_or(usize::MAX, |ceiling| ceiling.tokens),
        };
        let with_request_notes = |package: &str, correction_digest: String| {
            if request_notes.is_empty() {
                correction_digest
            } else {
                append_request_notes_with_budget(
                    package,
                    &correction_digest,
                    &request_notes,
                    notes_ceiling,
                )
            }
        };
        let evidence_text = &view.evidence_text;
        let full_view = || {
            evidence_text.full(
                || {
                    render_consult_member_view(
                        &snapshot.consult,
                        evidence,
                        previous_watermark,
                        root,
                    )
                },
                drift.as_ref(),
            )
        };
        let increment_view = || {
            evidence_text.increment(
                || {
                    prefrontal_core::evidence::render::render_member_increment_parts(
                        evidence,
                        previous_watermark,
                        current_watermark,
                        Some(root),
                    )
                },
                drift.as_ref(),
            )
        };
        let subject = format!("slot{slot}:{}", member.route_key);
        let carried_replacement = panel_round
            .selection_meta_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|meta| {
                meta["replacements"]
                    .as_array()?
                    .iter()
                    .rev()
                    .find(|entry| {
                        entry["slot"] == slot && entry["replacementRouteKey"] == member.route_key
                    })
                    .cloned()
            })
            .and_then(|entry| {
                entry["replacedRouteKey"]
                    .as_str()
                    .map(|route| format!("slot{slot}:{route}"))
            });
        // A seat never replaces itself (older panels recorded a kept route as a replacement).
        let replaces_subject = replaces_subject.or(carried_replacement.as_deref());
        let replaces_subject = replaces_subject.filter(|replaced| *replaced != subject);
        let budget_tokens = crate::consult::seat_prompt::seat_prompt_budget_tokens(member);
        let executed = executed_plan(snapshot)?;
        let class = ConsultClass::parse_alias(&executed.class).unwrap_or(ConsultClass::Evaluate);
        let (previous_prompt, previous_session) = self.previous_round_seat(
            ports.as_ref(),
            snapshot,
            slot,
            &subject,
            campaign.map(|_| submit_tool),
        )?;
        // A spec campaign ends when a round's convergence assessment returns
        // FOLD_AND_MINT (the owner loop), never because it reached the round
        // cap. Only other consults have a forced-final round at the cap.
        let forced_final =
            campaign.is_none() && snapshot.consult.round > i64::from(class.round_cap());
        let capacity_key = capacity_from_route_key(&member.route_key);
        // Public seats carry their own retained decision. Only records made by
        // the older panel surface fall back to the shared admission snapshot.
        // `prompt_layout` records whether this round's prompt appended to the seat's
        // previous prompt or was rebuilt, and why, so fallbacks can be counted.
        let exhaustion_reseat = replaces_subject.and_then(|subject| snapshot.attempts.iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Fanout && attempt.round == snapshot.consult.round && attempt.subject_key == subject)
            .max_by_key(|attempt| (attempt.created_at, attempt.attempt_n)))
            .filter(|attempt| crate::consult::panel_seating::output_exhausted(attempt))
            .map(|attempt| json!({"action": "reseat", "from_attempt_id": attempt.attempt_id, "to_route": member.route_key}));
        let registry_context_json = |prompt_layout: &Value| {
            let mut metadata = json!({
                "slot": slot,
                "member": member,
                "replaces_subject": replaces_subject,
                "forced_final": forced_final,
                "spec": snapshot.consult.kind == ConsultKind::Spec,
                "prompt_layout": prompt_layout,
                // Attribution bills the seat to the consumer that selected its panel.
                "consumer": prefrontal_core::module_name!(".athena"),
            });
            if picture_seat && prompt_layout["session"]["mode"] == "fresh" {
                metadata[repository_session::KEY] = json!({"version":1, "pictureSeat":true});
            }
            if replaces_subject.is_some_and(|subject| {
                snapshot.attempts.iter().any(|attempt| {
                    attempt.round == snapshot.consult.round
                        && attempt.phase == ConsultPhase::Fanout
                        && attempt.subject_key == subject
                        && review_reseat::PreStartSeatRefusal::of(attempt).is_some()
                        && review_reseat::ask_again_at(snapshot.attempts.iter(), attempt).is_none()
                })
            }) {
                metadata[review_reseat::RESEAT_ATTEMPT] = json!(consult_attempt_id(
                    &snapshot.consult.consult_id,
                    ConsultPhase::Fanout,
                    snapshot.consult.round,
                    &format!("slot{slot}:{}", member.route_key),
                    attempt_n,
                ));
            }
            if let Some(recovery) = exhaustion_reseat.as_ref() {
                metadata["outputExhaustionRecovery"] = recovery.clone();
            }
            let replacement = member.prompt_params["replacementDecisionID"].as_str();
            let surface = if replacement.is_some() {
                prefrontal_base::routing_cooldown::DecisionSurface::of_record(&member.prompt_params)
            } else {
                prefrontal_base::routing_cooldown::DecisionSurface::Legacy
            };
            route_metadata_json(
                Some(metadata.to_string()),
                &member.route_key,
                capacity_key.as_deref(),
                Some(replacement.unwrap_or(panel_round.admission_snapshot_ref.as_str())),
                surface,
                member.prompt_params["project_id"].as_str(),
            )
        };
        if let Some(campaign) = campaign {
            use crate::spec::campaign::spec_member_round_message;

            let inputs = match &mut view.spec_round_inputs {
                Some(inputs) => inputs,
                empty => empty.insert(SpecMemberRoundInputs::for_seating(
                    self,
                    ports.as_ref(),
                    &snapshot.consult,
                    campaign,
                )?),
            };
            let chosen = crate::consult::seat_prompt::choose_seat_prompt::<ManagerOpError>(
                &snapshot.consult.consult_id,
                snapshot.consult.round,
                &subject,
                previous_prompt,
                budget_tokens,
                |previous| {
                    Ok(spec_member_round_message(
                        inputs.appended_prompt(
                            previous,
                            campaign,
                            &increment_view().package,
                            snapshot.consult.round,
                        ),
                        submit_tool,
                    ))
                },
                || {
                    Ok(spec_member_round_message(
                        inputs.full_prompt(campaign, &full_view().package, snapshot.consult.round),
                        submit_tool,
                    ))
                },
            )?;
            let (material, dynamic_message) = crate::spec::campaign::spec_member_role_leg(
                ports.store().as_ref(),
                &campaign.campaign_id,
                chosen.text,
                &ports.require_live_tool_catalog("broca")?,
            )
            .map_err(|wire_err| ManagerOpError {
                code: wire_err.code,
                message: wire_err.message,
            })?;
            let chosen = crate::consult::seat_prompt::SeatPrompt {
                text: dynamic_message.as_str().to_string(),
                layout: chosen.layout,
            };
            return self.prepare_panel_seat_attempt(
                ports.clone(),
                snapshot,
                &subject,
                attempt_n,
                member,
                chosen,
                crate::campaign::PanelistMaterial {
                    role: material,
                    tools: Vec::new(),
                    grants: Default::default(),
                },
                budget_tokens,
                previous_session.as_ref().map_err(|rule| *rule),
                registry_context_json,
                Some(submit_tool),
            );
        }

        let part = partition_review_paragraph(ports.store().as_ref(), &snapshot.consult)?;
        let chosen = crate::consult::seat_prompt::choose_seat_prompt(
            &snapshot.consult.consult_id,
            snapshot.consult.round,
            &subject,
            previous_prompt,
            budget_tokens,
            |previous| {
                let view = increment_view();
                let correction_digest = with_request_notes(&view.package, view.correction_digest);
                let with_part = part
                    .as_ref()
                    .filter(|part| !previous.contains(part.as_str()))
                    .map(|part| format!("{previous}\n\n{part}"));
                Ok::<_, ManagerOpError>(crate::consult::seat_prompt::athena_appended_prompt(
                    with_part.as_deref().unwrap_or(previous),
                    &view.package,
                    &correction_digest,
                    snapshot.consult.round,
                    forced_final,
                ))
            },
            || {
                let view = full_view();
                let correction_digest = with_request_notes(&view.package, view.correction_digest);
                let prompt = member_consult_prompt(
                    &snapshot.consult.prompt_json,
                    snapshot.consult.panel_context.as_deref(),
                    &view.package,
                    &correction_digest,
                    snapshot.consult.round,
                    forced_final,
                );
                Ok(match &part {
                    Some(part) => format!("{part}\n\n{prompt}"),
                    None => prompt,
                })
            },
        )?;
        let (provider, model_id) = split_route_key(&member.route_key)?;
        let variant = member.prompt_params.get("variant").and_then(Value::as_str);
        let material = if snapshot.consult.kind == ConsultKind::Spec {
            // Older spec consults without a campaign row still use built-in role material.
            crate::campaign::PanelistMaterial {
                role: ports.resolve_role_material_for_dispatch_with_submit_tool(
                    "athena.panel_member",
                    "athena",
                    &provider,
                    &model_id,
                    variant,
                    &[],
                    Path::new(&snapshot.consult.caller_directory),
                    &format!("campaign:{}", snapshot.consult.consult_id),
                    100,
                    90,
                    submit_tool,
                )?,
                tools: Vec::new(),
                grants: Default::default(),
            }
        } else {
            let placement = prefrontal_core::manager::substrate::WorkerPlacement::from_model(
                &member.prompt_params,
            )
            .unwrap_or_default();
            ports
                .panelist_material(
                    &snapshot.consult,
                    &provider,
                    &model_id,
                    variant,
                    submit_tool,
                    &placement.harness,
                )
                .await
                .map_err(|error| ManagerOpError {
                    code: error.code,
                    message: error.message,
                })?
        };
        self.prepare_panel_seat_attempt(
            ports.clone(),
            snapshot,
            &subject,
            attempt_n,
            member,
            chosen,
            material,
            budget_tokens,
            previous_session.as_ref().map_err(|rule| *rule),
            registry_context_json,
            Some(submit_tool),
        )
    }

    /// Prepare one panel seat round. The round is first built in its fresh-session
    /// form (the append-only prompt with the seat's system text and tools); the session
    /// plan then decides whether it goes instead as the next turn of the session the
    /// seat's previous round answered in, carrying only what the round adds.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_panel_seat_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        subject: &str,
        attempt_n: i64,
        member: &PanelMember,
        chosen: crate::consult::seat_prompt::SeatPrompt,
        material: crate::campaign::PanelistMaterial,
        budget_tokens: usize,
        previous_session: Result<&crate::consult::seat_prompt::PreviousSeatSession, &'static str>,
        registry_context_json: impl Fn(&Value) -> Option<String>,
        submit_tool: Option<bool>,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        use crate::consult::seat_prompt::{
            continuation_payload, plan_seat_session, SeatSessionPlan,
        };
        use crate::seat_record::SeatRecordTool;
        use prefrontal_base::structured_output::SEND_FIELD;
        // Record the watermark used to render the prompt, not one from a new
        // lookup after preparation.
        let seated_watermark = snapshot
            .panel_round
            .as_ref()
            .filter(|round| round.round == snapshot.consult.round)
            .map(|round| round.evidence_watermark);
        let mut input = self.consult_attempt_input_with_watermark(
            ports.as_ref(),
            &snapshot.consult,
            ConsultPhase::Fanout,
            snapshot.consult.round,
            subject,
            attempt_n,
            &member.route_key,
            &member.prompt_params,
            chosen.text.clone(),
            None,
            Some(material.role),
            Value::Array(material.tools),
            registry_context_json(&chosen.layout),
            seated_watermark,
        )?;
        let mut fresh_payload: Value = serde_json::from_str(&input.send_payload_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        // Keep the payload aligned with the persona's negotiated submit_tool choice
        // before choosing a reusable session. A later probe must not add that tool
        // to a text-only seat.
        if submit_tool == Some(false) {
            fresh_payload.as_object_mut().unwrap().remove(SEND_FIELD);
        }
        // The daemon binds the transcript session even without a worker scope.
        // Only a seat with the frozen submit contract gets a recording declaration.
        let recording = (fresh_payload[SEND_FIELD]["mode"] == "submit_tool").then_some(
            match snapshot.consult.kind {
                ConsultKind::Verdict => SeatRecordTool::Claim,
                ConsultKind::Spec => SeatRecordTool::Finding,
            },
        );
        if let Some(tool) = recording {
            let declarations = fresh_payload["tools"]
                .as_array_mut()
                .ok_or_else(|| ManagerOpError::corrupt("panel seat tools must be an array"))?;
            super::panelist_send::ensure_seat_record_tool(declarations, tool);
        }
        input.send_payload_json = fresh_payload.to_string();
        input.payload_digest = payload_digest(&input.send_payload_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let plan = plan_seat_session(
            &snapshot.consult.consult_id,
            snapshot.consult.round,
            subject,
            &chosen.text,
            &chosen.layout,
            previous_session,
            &fresh_payload,
            budget_tokens,
        );
        let mut layout = chosen.layout;
        layout["session"] = plan.layout(previous_session.ok());
        input.registry_context_json = registry_context_json(&layout);
        if recording.is_some() || !material.grants.is_empty() {
            let mut context: Value =
                serde_json::from_str(input.registry_context_json.as_deref().unwrap_or("{}"))
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            if let Some(tool) = recording {
                context["seat_recording"] = json!(tool.tool_name());
            }
            if !material.grants.is_empty() {
                context[repository_session::CATALOG_PANELIST_GRANTS] = json!(material.grants);
            }
            input.registry_context_json = Some(context.to_string());
        }
        if let (
            SeatSessionPlan::Continue {
                session_id,
                message,
            },
            Ok(previous),
        ) = (&plan, previous_session)
        {
            input.session_id = session_id.clone();
            input.send_payload_json =
                continuation_payload(&fresh_payload, message, previous).to_string();
            if let Some(prior) = ports
                .store()
                .get_llm_attempt_lean(&previous.attempt_id)
                .map_err(ManagerOpError::store)?
            {
                let mut context: Value =
                    serde_json::from_str(input.registry_context_json.as_deref().unwrap_or("{}"))
                        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
                repository_session::inherit_session(&mut context, &prior);
                input.registry_context_json = Some(context.to_string());
            }
            input.payload_digest = payload_digest(&input.send_payload_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        }
        let outcome = ports
            .store()
            .prepare_llm_attempt(&input, input.next_action_at)
            .map_err(ManagerOpError::store)?;
        // Only a new row is progress: kicking after an existing one reran the drive at once,
        // and a pass that re-prepared the same seat each time spun the consult.
        let inserted = matches!(outcome, WriteOnceOutcome::Inserted(_));
        let attempt = match outcome {
            WriteOnceOutcome::Inserted(row)
            | WriteOnceOutcome::ExistingIdentical(row)
            | WriteOnceOutcome::ExistingMismatch(row) => row,
        };
        if inserted && tokio::runtime::Handle::try_current().is_ok() {
            self.kick_consult(ports.as_ref(), snapshot.consult.consult_id.clone());
        }
        Ok(attempt)
    }

    async fn panel_runner_supports_pictures(&self, member: &PanelMember) -> bool {
        let Ok((provider, model)) = split_route_key(&member.route_key) else {
            return false;
        };
        let placement =
            prefrontal_core::manager::substrate::WorkerPlacement::from_model(&member.prompt_params)
                .unwrap_or_default();
        let Ok(consumer) = self
            .work
            .llm_runner_consumer_for_placement(&placement)
            .await
        else {
            return false;
        };
        consumer.adopt_open_advertised().await
            && self
                .ctx
                .route_cooldown_recorder
                .model_fact(provider, model)
                .await
                .is_ok_and(|fact| fact.supports_vision == Some(true))
    }

    /// What this panel seat sent in the previous round, read back from the stored send
    /// so this round can append to its prompt byte for byte, and the Broca session that
    /// round answered in when this round may continue it.
    ///
    /// The seat's prompt belongs to the slot: a replacement member in the same slot
    /// continues the slot's prompt. The prompt comes from the same member's answered
    /// round when there is one, otherwise from an attempt with the same route, then one
    /// that was actually sent, then the latest. The session continues only from the same
    /// member's answered round: that session ends with the round's answer. When there is
    /// no such session, the error names the rule that sends this round to a fresh one.
    #[allow(clippy::type_complexity)]
    pub fn previous_round_seat(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        slot: usize,
        subject: &str,
        spec_submit_tool: Option<bool>,
    ) -> Result<
        (
            crate::consult::seat_prompt::PreviousSeatPrompt,
            Result<crate::consult::seat_prompt::PreviousSeatSession, &'static str>,
        ),
        ManagerOpError,
    > {
        use crate::consult::seat_prompt::{seat_surface, PreviousSeatPrompt, PreviousSeatSession};
        let round = snapshot.consult.round;
        if round <= 0 {
            return Ok((PreviousSeatPrompt::FirstRound, Err("first_round")));
        }
        let slot_prefix = format!("slot{slot}:");
        let in_slot = snapshot.attempts.iter().filter(|attempt| {
            attempt.phase == ConsultPhase::Fanout
                && attempt.round == round - 1
                && attempt.subject_key.starts_with(&slot_prefix)
        });
        let answered = in_slot
            .clone()
            .filter(|attempt| {
                attempt.subject_key == subject && attempt.state == LlmAttemptState::Replied
            })
            .max_by_key(|attempt| (attempt.created_at, attempt.attempt_n));
        let Some(previous) = answered.or_else(|| {
            in_slot.max_by_key(|attempt| {
                (
                    attempt.subject_key == subject,
                    attempt.sent_at.is_some(),
                    attempt.created_at,
                    attempt.attempt_n,
                )
            })
        }) else {
            return Ok((PreviousSeatPrompt::Unavailable, Err("no_previous_round")));
        };
        let mut payload = ports
            .store()
            .get_llm_attempt_payload(&previous.attempt_id)
            .map_err(ManagerOpError::store)?
            .and_then(|payload| serde_json::from_str::<Value>(&payload).ok());
        if let Some(payload) = &mut payload {
            // The append-only prompt belongs to the slot, but its carry listing
            // belongs only to the attempt that held those rows.
            super::attempts::carry_block::strip(payload, previous)?;
        }
        let Some((payload, surface)) = payload
            .and_then(|payload| seat_surface(&payload).map(|surface| (payload, surface)))
            .filter(|(_, surface)| !surface.prompt.is_empty())
        else {
            return Ok((
                PreviousSeatPrompt::Unavailable,
                Err("previous_session_unusable"),
            ));
        };
        // A spec round carries recording instructions in its message. Rebuild when
        // the offer changes so a text-mode seat never inherits those instructions.
        if spec_submit_tool.is_some_and(|submit_tool| {
            submit_tool != (surface.structured_output["mode"] == "submit_tool")
        }) {
            return Ok((PreviousSeatPrompt::Unavailable, Err("submit_mode_changed")));
        }
        let prompt = PreviousSeatPrompt::Found(surface.prompt.clone());
        let session = if previous.subject_key != subject {
            Err("replacement_seat")
        } else if repository_session::context(previous)[repository_session::KEY]
            [repository_session::MODULE_HOOKS]
            == true
        {
            // Its scope ended with the round, and with it the plan's hooks.
            Err("previous_session_had_module_hooks")
        } else if previous.state != LlmAttemptState::Replied {
            Err("previous_round_unanswered")
        } else {
            let reply_tokens = previous
                .usage_json
                .as_deref()
                .and_then(|usage| serde_json::from_str::<Value>(usage).ok())
                .and_then(|usage| broca_usage_from_value(Some(&usage)))
                .map(|usage| usage.output_tokens);
            // The reply size stays unknown when usage is absent or unparsable
            // (runners without usage reporting leave no usage_json); the budget
            // gate counts unknown as zero and the provider's context-ceiling
            // handling catches a real overflow. See `plan_seat_session`.
            // Read affinity from the session's first send, not a later round
            // that older code may have persisted without the caller's key.
            let first = snapshot
                .attempts
                .iter()
                .filter(|attempt| attempt.session_id == previous.session_id)
                .min_by_key(|attempt| (attempt.round, attempt.created_at, attempt.attempt_n))
                .unwrap_or(previous);
            let first_payload = if first.attempt_id == previous.attempt_id {
                payload.clone()
            } else {
                ports
                    .store()
                    .get_llm_attempt_payload(&first.attempt_id)
                    .map_err(ManagerOpError::store)?
                    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                    .unwrap_or_else(|| payload.clone())
            };
            Ok(PreviousSeatSession {
                attempt_id: previous.attempt_id.clone(),
                session_id: previous.session_id.clone(),
                send_id: previous.send_id.clone(),
                model: payload["model"].clone(),
                conversation_key: first_payload
                    .get("conversation_key")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        consult_conversation_key(
                            &snapshot.consult.consult_id,
                            subject,
                            ConsultPhase::Fanout.token(),
                        )
                    }),
                reply_tokens: surface
                    .prior_reply_tokens
                    .and_then(|prior| reply_tokens.map(|reply| prior.saturating_add(reply))),
                surface,
            })
        };
        Ok((prompt, session))
    }
}

/// Routing's own explanation of a `package_unmeetable` panel shortfall, for a
/// refusal the caller acts on. Routing sends `detail` either as a sentence or
/// as `{message, package_tokens, causes}`, where each `package_too_large` cause
/// carries the seat's `budget_tokens`. The largest of those budgets is the size
/// the caller can cut the package to, so the reply names it.
pub fn package_shortfall_reason(shortfall: &Value) -> String {
    let detail = &shortfall["detail"];
    let message = detail
        .as_str()
        .or_else(|| detail["message"].as_str())
        .filter(|text| !text.trim().is_empty())
        .unwrap_or("package_unmeetable")
        .trim_end_matches('.');
    let largest_budget = detail["causes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|cause| cause["reason"] == "package_too_large")
        .filter_map(|cause| cause["detail"]["budget_tokens"].as_u64())
        .max();
    match largest_budget {
        Some(budget) => {
            format!("{message}. The largest seat that fell short reads up to {budget} tokens")
        }
        None => message.to_owned(),
    }
}

/// A seat that could not see what it asked for, and what it lacked. Its positions
/// are reported but excluded from agreement and the disagreement ratio.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlindSeat {
    pub member: String,
    pub lacked: Vec<Value>,
}

/// A seat is blind only when it received no evidence at all. The package watermark
/// records initial/shared evidence; successful follow-ups must publish evidence IDs.
/// Unanswered requests remain diagnostics even when other evidence was served.
pub fn blind_seats_from(
    rounds: &[(
        i64,
        Vec<ResolvedRequest>,
        Vec<prefrontal_core::consult::RequestExecutionRecord>,
    )],
    verdict_records: &[&prefrontal_core::consult::MemberVerdictRecord],
) -> Vec<BlindSeat> {
    let mut refused = BTreeMap::<(String, String), (i64, Value)>::new();
    let mut answered = BTreeSet::<(String, String)>::new();
    let mut served = verdict_records
        .iter()
        .filter(|record| record.based_on > 0)
        .map(|record| record.member_key.clone())
        .collect::<BTreeSet<_>>();
    for (round, requests, executions) in rounds {
        for execution in executions {
            let Some(request) = requests
                .iter()
                .find(|request| request.key == execution.request_key)
            else {
                continue;
            };
            for contribution in &request.contributions {
                let key = (
                    contribution.member_id.clone(),
                    execution.request_key.clone(),
                );
                match (&execution.error_json, execution.state) {
                    (Some(error), _) => {
                        let error = serde_json::from_str::<Value>(error)
                            .unwrap_or_else(|_| Value::String(error.clone()));
                        refused.insert(key, (*round, error));
                    }
                    (None, RequestState::Failed) => {
                        refused.insert(key, (*round, json!("request failed")));
                    }
                    (None, RequestState::Executed) => {
                        answered.insert(key);
                        if execution
                            .unit_ids_json
                            .as_deref()
                            .and_then(|raw| serde_json::from_str::<Vec<String>>(raw).ok())
                            .is_some_and(|ids| !ids.is_empty())
                        {
                            served.insert(contribution.member_id.clone());
                        }
                    }
                    (None, RequestState::Pending) => {}
                }
            }
        }
    }
    let mut lacked = BTreeMap::<String, Vec<Value>>::new();
    for ((member, request_key), (round, error)) in refused {
        if answered.contains(&(member.clone(), request_key.clone())) {
            continue;
        }
        lacked.entry(member).or_default().push(json!({
            "round": round,
            "requestKey": request_key,
            "error": error,
        }));
    }
    let mut latest = BTreeMap::<&str, &prefrontal_core::consult::MemberVerdictRecord>::new();
    for record in verdict_records {
        let entry = latest.entry(record.member_key.as_str()).or_insert(record);
        if record.round > entry.round {
            *entry = record;
        }
    }
    for (member, record) in latest {
        let still_asking = serde_json::from_str::<Value>(&record.verdict_json)
            .ok()
            .and_then(|verdict| {
                verdict
                    .get("verdict_status")
                    .and_then(Value::as_str)
                    .map(|status| status == "need_more_context")
            })
            .unwrap_or(false);
        if still_asking || !served.contains(member) {
            lacked.entry(member.to_string()).or_default().push(json!({
                "round": record.round,
                "reason": "no evidence served to this seat",
            }));
        }
    }
    lacked
        .into_iter()
        .filter(|(member, _)| !served.contains(member))
        .map(|(member, lacked)| BlindSeat { member, lacked })
        .collect()
}

/// Count distinct delivering seats across all rounds, independently of evidence
/// coverage or whether a seat was replaced or died after an earlier verdict.
pub fn delivering_members(records: &[&prefrontal_core::consult::MemberVerdictRecord]) -> usize {
    records
        .iter()
        .map(|record| record.member_key.as_str())
        .collect::<BTreeSet<_>>()
        .len()
}

/// The verdicts that count toward agreement: every seat except the blind ones.
pub fn sighted_verdicts(
    processed: &[prefrontal_core::consult::ProcessedVerdict],
    blind: &[BlindSeat],
) -> Vec<prefrontal_core::consult::ProcessedVerdict> {
    processed
        .iter()
        .filter(|verdict| !blind.iter().any(|seat| seat.member == verdict.member_id))
        .cloned()
        .collect()
}

/// How round 0's panel selection ended: stopped (refused, terminal or parked; the
/// value is the drive loop's "advanced" flag) or a fresh panel ready to record.
pub enum RoundZeroSelection {
    Stopped(bool),
    Fresh(PanelRoundInput),
}

/// The synthesizer pin a consult's aggregator should use, before routing's
/// admission check. Sources, in order:
/// 1. the chair selected independently through routing at round-0 seating,
///    frozen in `selection_meta_json.pins.synthesizer`; older records carry
///    routing's panel-policy pin there instead (a frozen `null` means "no pin");
/// 2. for a consult seated before routing returned pins, the pin in its
///    `effective_config_json` (current core never writes one there);
/// 3. otherwise none, and a legacy consult's aggregator inherits slot 0's route.
///
/// Reading the pin from the seated record means a later edit of the routing
/// pin never changes the aggregator of a consult that is already seated.
pub fn consult_synthesizer_pin(
    consult: &prefrontal_core::consult::ConsultRecord,
    round_zero: Option<&PanelRoundRecord>,
) -> Option<EffectiveSynthesizerConfig> {
    if let Some(switched) = provider_wall_synthesizer_pin(consult) {
        return Some(switched);
    }
    match frozen_synthesizer_pin(consult, round_zero) {
        Some(frozen) => frozen,
        None => synthesizer_pin_from_config(consult.effective_config_json.as_deref()),
    }
}

/// Whether the consult's chair is a pin its caller set for this one consult
/// (the synthesizer named in `effective_config_json`, which only consults
/// seated before routing chose chairs carry). Such a chair is the caller's
/// explicit choice and is never replaced, not even by the same model on
/// another account. A chair frozen at round-0 seating came from routing,
/// which applies the consumer's own settings when asked again.
pub fn synthesizer_pin_is_callers(
    consult: &prefrontal_core::consult::ConsultRecord,
    round_zero: Option<&PanelRoundRecord>,
) -> bool {
    provider_wall_synthesizer_pin(consult).is_none()
        && frozen_synthesizer_pin(consult, round_zero).is_none()
        && synthesizer_pin_from_config(consult.effective_config_json.as_deref()).is_some()
}

pub(crate) fn synthesizer_pinned_by_person(
    consult: &ConsultRecord,
    round_zero: Option<&PanelRoundRecord>,
) -> bool {
    synthesizer_pin_is_callers(consult, round_zero)
        || round_zero
            .and_then(|round| round.selection_meta_json.as_deref())
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .is_some_and(|meta| meta["pins"]["synthesizerPinnedByOperator"] == true)
}

pub(super) fn provider_wall_synthesizer_pin(
    consult: &prefrontal_core::consult::ConsultRecord,
) -> Option<EffectiveSynthesizerConfig> {
    let config: Value = serde_json::from_str(consult.effective_config_json.as_deref()?).ok()?;
    serde_json::from_value(config["providerWallSynthesizerPin"].clone()).ok()
}

/// Whether two `provider/model` route keys name the same model, whatever the
/// provider: `anthropic-platform/claude-opus-5-5` (an API key) and
/// `anthropic/claude-opus-5-5` (the subscription) are one model.
pub fn same_chair_model(route: &str, other: &str) -> bool {
    let model = |route: &str| {
        route
            .split_once('/')
            .map(|(_, model)| model.trim().to_string())
            .filter(|model| !model.is_empty())
    };
    model(route).is_some_and(|model_id| Some(model_id) == model(other))
}

/// The pin frozen by a consult's round-0 seating. `None` when nothing was
/// frozen: no round 0 yet, a record that only carries a refusal, or a record
/// seated before routing returned `pins`. `Some(None)` when an older record
/// explicitly froze the absence of a synthesizer pin.
pub fn frozen_synthesizer_pin(
    consult: &prefrontal_core::consult::ConsultRecord,
    round_zero: Option<&PanelRoundRecord>,
) -> Option<Option<EffectiveSynthesizerConfig>> {
    let round_zero = round_zero.filter(|round| round_zero_is_seating(consult, round))?;
    let meta: Value = serde_json::from_str(round_zero.selection_meta_json.as_deref()?).ok()?;
    synthesizer_pin_from_selection_policy(&meta)
}

/// The chair route in round 0's `selection_meta_json`. The same field reads
/// older panel-policy pins. `None` when the record carries no `pins` object;
/// `Some(None)` when an older record explicitly froze no synthesizer pin.
pub fn synthesizer_pin_from_selection_policy(
    meta: &Value,
) -> Option<Option<EffectiveSynthesizerConfig>> {
    let pins = meta.get("pins").filter(|pins| pins.is_object())?;
    Some(
        serde_json::from_value::<EffectiveSynthesizerConfig>(pins["synthesizer"].clone())
            .ok()
            .filter(|pin| !pin.model.trim().is_empty()),
    )
}

/// Whether a stored round-0 record seated the consult. Core also stores the
/// record of a selection it refused (`panel_unavailable`, including a
/// `size_reduced` reply it refused as too narrow; `diversity_unmeetable`;
/// `package_unmeetable`), so the refusal can be explained; such a record seats
/// nobody and freezes no synthesizer pin. A record with no seated member is
/// not a seating either.
pub fn round_zero_is_seating(
    consult: &prefrontal_core::consult::ConsultRecord,
    round_zero: &PanelRoundRecord,
) -> bool {
    let seated = serde_json::from_str::<Vec<Option<Value>>>(&round_zero.panel_json)
        .is_ok_and(|slots| slots.iter().any(Option::is_some));
    let package_refused = round_zero
        .shortfall_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|shortfall| shortfall["code"] == "package_unmeetable");
    let breadth_refused = matches!(
        consult.terminal_reason.as_deref(),
        Some("panel_unavailable" | "panel_diversity_unmeetable")
    );
    seated && !package_refused && !breadth_refused
}

/// A synthesizer pin that routing admitted for one aggregator dispatch. Routing
/// records a decision when it admits a pin; `decision_id` names it so the
/// aggregator attempt can report its outcome against that decision.
pub struct AdmittedSynthesizerPin {
    pub pin: EffectiveSynthesizerConfig,
    pub prompt_params: Value,
    pub capacity_key: String,
    pub decision_id: String,
    pub decision_surface: prefrontal_base::routing_cooldown::DecisionSurface,
    pub credit_reselected_from: Option<String>,
    pub review_reselected_from: Option<(String, String)>,
}

/// One exact consult route admitted by routing with no fallback. `prompt_params` carries
/// routing's Broca runner; `decision_id` names the decision routing recorded,
/// so the attempt can report its outcome against it.
pub struct AdmittedConsultRoute {
    pub route_key: String,
    pub model_json: String,
    pub prompt_params: Value,
    pub capacity_key: String,
    pub decision_id: String,
    pub decision_surface: prefrontal_base::routing_cooldown::DecisionSurface,
}

/// The capacity key to record for an admitted route: routing's own, or the
/// route key's provider/model when routing's reply carried none.
pub fn admitted_capacity_key(admitted: &AdmittedConsultRoute, route_key: &str) -> Option<String> {
    Some(admitted.capacity_key.clone())
        .filter(|key| !key.is_empty())
        .or_else(|| capacity_from_route_key(route_key))
}

/// Apply the synthesizer pin over an inherited aggregator route. Shared by the
/// verdict Synthesize leg and the spec merge leg so the pin cannot silently
/// cover only one of them again: it shipped claiming to route "the aggregator
/// seat" while the spec aggregator kept slot-0 inheritance, and the operator
/// found out from a token audit, not from any error.
pub fn synthesizer_pinned_route(
    pinned: Option<&AdmittedSynthesizerPin>,
    inherited_route_key: &str,
    inherited_prompt_params: &Value,
) -> (String, Value) {
    match pinned {
        Some(admitted) => {
            let pin = &admitted.pin;
            let mut params = admitted.prompt_params.clone();
            if let Some(variant) = pin.variant.as_deref() {
                params["variant"] = json!(variant);
            }
            (pin.model.clone(), params)
        }
        None => (
            inherited_route_key.to_string(),
            inherited_prompt_params.clone(),
        ),
    }
}

/// Attempt error codes that mean the model's own output was refused: the reply
/// arrived and this module's decoder could not use it. Read off the consult harvest
/// paths in `worker_liveness/runtime.rs`, which record each of these on the attempt
/// row. Module-internal failures recorded on the same rows (`*_read_failed`,
/// `*_write_failed`, `*_serialize_failed`, `panel_round_missing`) are deliberately
/// absent: they are this module failing, and they say nothing about the route.
pub const MODEL_OUTPUT_REFUSAL_CODES: &[&str] = &[
    "classifier_output_invalid",
    "campaign_plan_schema_rejected",
    "proposal_schema_rejected",
    "discussion_repost",
    "member_reply_unparseable",
    "member_reply_schema",
    "member_reply_invalid",
    "member_verdict_not_normalizable",
    "member_verdict_invalid_shape",
    "aggregator_reply_unparseable",
    "aggregator_reply_schema",
    "aggregator_reply_invalid",
    "aggregator_assessment_reask",
    SPEC_CHAIR_SUPPLY_REASK_CODE,
    SPEC_CHAIR_SUPPLY_CORRECTION_INVALID_CODE,
    "aggregator_emission_postcondition",
    "structured_output_validation_failed",
    "replace_section_format",
    "ruling_application_refused",
    prefrontal_core::campaign::spec::OWNER_REPLACEMENT_PROTECTED,
    prefrontal_core::campaign::spec::RULING_UNREVISED_SECTIONS,
    prefrontal_core::campaign::spec::RULING_FOLD_GUARD,
    prefrontal_core::campaign::spec::RULING_MOVE_GUARD,
    prefrontal_core::campaign::spec::FOLD_OVER_BUDGET,
    "merge_output_unparseable",
    "synthesizer_output_unparseable",
    "synthesizer_output_invalid",
    "gather_output_invalid",
];

/// The cancel-grace code for a run that reached a terminal substrate state inside
/// its window and still produced nothing usable. That is the model failing to
/// finish, unlike the sibling grace codes (missing, active, unqueryable run), which
/// describe a substrate the module could not read.
pub const GRACE_DEADLINE_EXHAUSTED_CODE: &str = "cancel_grace_terminal_without_result_superseded";

pub fn synthesizer_pin_from_config(raw: Option<&str>) -> Option<EffectiveSynthesizerConfig> {
    raw.and_then(|raw| serde_json::from_str::<EffectiveAthenaConfig>(raw).ok())
        .and_then(|config| config.synthesizer)
        .filter(|pin| !pin.model.trim().is_empty())
}

#[cfg(any(test, feature = "test-support"))]
pub fn consult_class(executed_raw: Option<&str>, requested_raw: Option<&str>) -> String {
    fn class_from_plan(raw: &str) -> Option<String> {
        serde_json::from_str::<Value>(raw).ok().and_then(|plan| {
            plan.get("executedPlan")
                .and_then(|executed| executed.get("class"))
                .or_else(|| {
                    plan.get("requestedPlan")
                        .and_then(|requested| requested.get("class"))
                })
                .or_else(|| plan.get("class"))
                .and_then(Value::as_str)
                .map(str::to_ascii_lowercase)
        })
    }
    let class = executed_raw
        .and_then(class_from_plan)
        .or_else(|| requested_raw.and_then(class_from_plan))
        .unwrap_or_else(|| "evaluate".to_string());
    match class.as_str() {
        "audit" | "design_review" | "evaluate" | "diagnose" | "explain" => class,
        _ => "evaluate".to_string(),
    }
}

pub fn panel_route_keys(raw: Option<&str>) -> Vec<String> {
    raw.and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default()
        .iter()
        .filter_map(|member| member.get("routeKey").and_then(Value::as_str))
        .map(str::to_string)
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelSeatingSummary {
    pub requested: Option<usize>,
    pub seated: Option<usize>,
    pub initially_admitted: Option<usize>,
    pub shortfall_code: Option<String>,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shortfall_text: Option<String>,
}

/// A panel shortfall's causes, wherever the reply puts them: core's own
/// shortfalls list them at `causes`, routing's panel answer at `detail.causes`.
pub fn panel_shortfall_causes(shortfall: Option<&Value>) -> impl Iterator<Item = &Value> {
    let shortfall = shortfall.into_iter();
    shortfall
        .flat_map(|shortfall| {
            [
                shortfall.get("causes"),
                shortfall
                    .get("detail")
                    .and_then(|detail| detail.get("causes")),
            ]
        })
        .flatten()
        .filter_map(Value::as_array)
        .flatten()
}

/// Older panels can keep a histogram in place of some rejected catalog routes.
/// Core mirrors Routing's list at the top level, so use one copy of the counts.
pub(crate) fn omitted_candidate_causes(
    shortfall: &Value,
) -> Option<&serde_json::Map<String, Value>> {
    shortfall["candidateSummary"]["omittedByReason"]
        .as_object()
        .or_else(|| shortfall["detail"]["candidateSummary"]["omittedByReason"].as_object())
}

pub fn panel_capacity_retry_at(shortfall: Option<&Value>, now: i64) -> Option<i64> {
    shortfall
        .into_iter()
        .chain(panel_shortfall_causes(shortfall))
        .flat_map(|cause| [Some(cause), cause.get("detail")].into_iter().flatten())
        .filter_map(|value| {
            let typed =
                serde_json::from_value::<cortexkit_role_routing::errors::Refusal>(value.clone())
                    .ok();
            typed
                .and_then(|refusal| refusal.wait_until_ms())
                .and_then(|at| i64::try_from(at).ok())
                .or_else(|| value.get("reset_at_ms").and_then(Value::as_i64))
                .or_else(|| {
                    value
                        .get("retry_after_ms")
                        .and_then(Value::as_i64)
                        .map(|delay| now.saturating_add(delay))
                })
        })
        .filter(|at| *at > now)
        .min()
}

pub fn earliest_panel_reset(shortfall: Option<&Value>) -> Option<i64> {
    panel_shortfall_causes(shortfall)
        .filter_map(prefrontal_base::routing_wait::panel_cause_reset_ms)
        .min()
}

/// Routing's refusal to wait on when a panel came back short because accounts
/// were at their concurrency caps: the capacity refusal
/// ([`crate::routing_wait::concurrency_full_reset`]) carried by a shortfall cause
/// with the earliest reset. The consult drive waits until the reset or, if it
/// already passed, schedules a bounded recheck before selecting again.
pub fn concurrency_full_panel_error(shortfall: Option<&Value>) -> Option<String> {
    earliest_capacity_refusal(panel_shortfall_causes(shortfall).filter_map(capacity_cause_refusal))
}

fn capacity_cause_refusal(cause: &Value) -> Option<cortexkit_role_routing::errors::Refusal> {
    serde_json::from_value(cause.get("detail")?.clone()).ok()
}

fn earliest_capacity_refusal(
    refusals: impl Iterator<Item = cortexkit_role_routing::errors::Refusal>,
) -> Option<String> {
    refusals
        .filter_map(|refusal| {
            Some((
                prefrontal_base::routing_wait::concurrency_full_reset(&refusal)?,
                refusal,
            ))
        })
        .min_by_key(|(reset, _)| *reset)
        .map(|(_, refusal)| prefrontal_base::routing_cooldown::v1_select_refusal_error(&refusal))
}

pub fn panel_requested_size(plan: &Value) -> Option<usize> {
    plan.get("panel_spec")
        .or_else(|| plan.get("panelSpec"))
        .and_then(|panel| panel.get("size"))
        .and_then(Value::as_u64)
        .map(|size| size.max(1) as usize)
}

// Count either requested panel members or planned groups of files. Keep at
// least half, and at least two when more than one was requested: one surviving
// reviewer cannot represent a panel, and one reviewed group leaves every other
// group unchecked.
pub const MINIMUM_MULTI_REVIEW_BREADTH: usize = 2;

pub fn minimum_surviving_breadth(planned: usize) -> usize {
    planned.div_ceil(2).max(if planned >= 2 {
        MINIMUM_MULTI_REVIEW_BREADTH
    } else {
        1
    })
}

/// Reasons a route was turned away that could clear and let a seat fill, in the
/// order a panel shortfall's cause counts list them.
const SEAT_FILLING_CAUSES: &[&str] = &[
    "quota_exhausted",
    "below_iq_floor",
    "cooldown",
    "cooldown_active",
    "backoff",
    "backoff_active",
    "capability",
];

/// Reasons that only describe the catalog (models that are not chat models,
/// retired, unplaced, excluded or offline). They are counted after every other
/// reason so they don't hide the ones a reader can act on.
const CATALOG_NOISE_CAUSES: &[&str] = &[
    "deprecated_upstream",
    "excluded_by_operator",
    "unavailable",
    "unscored_awaiting_placement",
];

/// The label a cause is counted under. Routing names each kind of non-chat model
/// separately (`not_chat_model:embedding`, ...); they count as one group.
fn cause_count_label(reason: &str) -> &str {
    if reason.starts_with("not_chat_model:") {
        "not_chat_model:*"
    } else {
        reason
    }
}

/// Sort key for a counted cause: seat-filling reasons first in their listed
/// order, then other reasons, then catalog noise, each group alphabetical.
fn cause_count_order(reason: &str) -> (u8, usize, String) {
    if let Some(index) = SEAT_FILLING_CAUSES
        .iter()
        .position(|cause| *cause == reason)
    {
        (0, index, String::new())
    } else if CATALOG_NOISE_CAUSES.contains(&reason) || reason == "not_chat_model:*" {
        (2, 0, reason.to_string())
    } else {
        (1, 0, reason.to_string())
    }
}

pub fn panel_shortfall_text(
    requested: Option<usize>,
    seated: Option<usize>,
    shortfall: &Value,
) -> Option<String> {
    panel_shortfall_text_with_delivery(requested, seated, shortfall, None, &BTreeMap::new())
}

pub fn panel_shortfall_text_with_delivery(
    requested: Option<usize>,
    seated: Option<usize>,
    shortfall: &Value,
    delivered_verdict_seats: Option<usize>,
    successful_retries: &BTreeMap<String, (usize, String)>,
) -> Option<String> {
    let code = shortfall.get("code")?.as_str()?;
    if code == "package_unmeetable" && shortfall["packageDiagnostics"]["spec"].is_object() {
        use crate::consult::panel_seating::{spec_round_routing_facts, SpecRoutingShortfall};
        let count = |key: &str, fallback: Option<usize>| {
            shortfall[key]
                .as_u64()
                .map(|value| value as usize)
                .or(fallback)
        };
        let requested = count("requested", requested);
        let seated = count("seated", seated);
        let summary = SpecRoutingShortfall::new(
            Some(shortfall),
            requested.unwrap_or(2).saturating_sub(seated.unwrap_or(0)),
            false,
            now_ms(),
        );
        let facts = spec_round_routing_facts(shortfall, &summary);
        let number =
            |value: Option<usize>| value.map_or_else(|| "?".to_string(), |value| value.to_string());
        return Some(format!(
            "Routing seated {} of {} reviewers. The JSON below gives routing's shortfalls, the package size by part, and each seated reviewer's package budget.\n\n```json\n{}\n```",
            number(seated), number(requested), serde_json::to_string_pretty(&facts).ok()?,
        ));
    }
    let suppress_size_reduced = code == "size_reduced"
        && requested
            .zip(delivered_verdict_seats)
            .is_some_and(|(requested, delivered)| delivered >= requested);
    let mut counts = BTreeMap::<String, usize>::new();
    let mut execution_counts = BTreeMap::<String, usize>::new();
    let mut execution_details = Vec::new();
    let mut named_near_misses = Vec::new();
    let mut seen_near_misses = std::collections::BTreeSet::new();
    let mut actionable_near_miss_count = 0;
    const ACTIONABLE_CAUSES: &[&str] = &[
        "quota_exhausted",
        "below_iq_floor",
        "family_duplicate",
        "package_exceeds_ceiling",
        "package_too_large",
        "cooldown",
        "cooldown_active",
        "backoff_active",
        "capability",
        "family_unlabeled",
    ];
    // Core's own shortfalls list causes at `causes`; routing's panel answer puts
    // them at `detail.causes`. A shortfall core recorded from routing's answer
    // carries both, with routing's entries already copied to the top level, so a
    // routing entry that the top-level list already holds is read only once.
    let top_level_causes: Vec<&Value> = shortfall
        .get("causes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .collect();
    let routing_causes = shortfall["detail"]["causes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|cause| !top_level_causes.contains(cause));
    let mut earliest_quota_reset: Option<i64> = None;
    for cause in top_level_causes.iter().copied().chain(routing_causes) {
        // A missing-seat entry repeats the shortfall code the text already
        // states; counting it again would read as extra route rejections.
        if cause["source"] == "routing_shortfall" {
            continue;
        }
        if let Some(original_reason) = cause.get("reason").and_then(Value::as_str) {
            let retry = cause
                .get("attemptId")
                .and_then(Value::as_str)
                .and_then(|attempt_id| successful_retries.get(attempt_id));
            let retry_label = retry.map(|(count, _)| successful_retry_label(*count));
            let reason = retry_label.as_deref().unwrap_or(original_reason);
            if matches!(original_reason, "member_died" | "provider_refused") {
                *execution_counts.entry(reason.to_string()).or_default() += 1;
                if execution_details.len() < 3 {
                    if let Some(model) = cause["model"].as_str() {
                        let detail = retry
                            .map(|(_, detail)| detail.as_str())
                            .or_else(|| cause["detail"].as_str())
                            .unwrap_or("");
                        let named =
                            format!("{model}: {reason} ({})", truncate_utf8_bytes(detail, 160));
                        if !execution_details.contains(&named) {
                            execution_details.push(named);
                        }
                    }
                }
                continue;
            }
            // Keep every per-route rejection in shortfall.causes. When funnel
            // counts are present, report cumulative eligibility instead of
            // treating rejected catalog rows as independent lost seats.
            if shortfall["funnel"].is_object() {
                continue;
            }
            if original_reason == "quota_exhausted" {
                let reset = prefrontal_base::routing_wait::panel_cause_reset_ms(cause);
                earliest_quota_reset = earliest_quota_reset.into_iter().chain(reset).min();
            }
            *counts
                .entry(cause_count_label(reason).to_string())
                .or_default() += 1;
            if ACTIONABLE_CAUSES.contains(&reason) || retry.is_some() {
                if let Some(model) = cause.get("model").and_then(Value::as_str) {
                    let key = (model.to_string(), reason.to_string());
                    if seen_near_misses.insert(key) {
                        actionable_near_miss_count += 1;
                        if actionable_near_miss_count <= 3 {
                            let detail = retry
                                .map(|(_, detail)| {
                                    format!(" ({})", truncate_utf8_bytes(detail, 160))
                                })
                                .or_else(|| {
                                    cause
                                        .get("detail")
                                        .and_then(Value::as_str)
                                        .filter(|detail| !detail.is_empty())
                                        .map(|detail| {
                                            format!(" ({})", truncate_utf8_bytes(detail, 160))
                                        })
                                })
                                .unwrap_or_default();
                            named_near_misses.push(format!("{model}: {reason}{detail}"));
                        }
                    }
                }
            }
        }
    }
    let omitted = omitted_candidate_causes(shortfall);
    if !shortfall["funnel"].is_object() {
        for (reason, count) in omitted.into_iter().flatten() {
            if let Some(count) = count.as_u64().and_then(|count| usize::try_from(count).ok()) {
                let entry = counts
                    .entry(cause_count_label(reason).to_string())
                    .or_default();
                *entry = entry.saturating_add(count);
            }
        }
    }
    let initially_admitted = shortfall["funnel"]["initiallyAdmitted"]
        .as_u64()
        .map(|count| count as usize)
        .or(seated);
    let live_seated = delivered_verdict_seats.or(seated);
    let requested = requested.map_or_else(|| "unknown".to_string(), |count| count.to_string());
    let mut text = if let Some(initial) = initially_admitted
        .filter(|initial| delivered_verdict_seats.is_some_and(|live| live != *initial))
    {
        format!(
            "requested {requested}, seated {initial}, replied {}",
            live_seated.unwrap()
        )
    } else {
        format!(
            "requested {requested}, seated {}",
            live_seated.map_or_else(|| "unknown".to_string(), |count| count.to_string())
        )
    };
    if !suppress_size_reduced {
        text.push_str(&format!(": {code}"));
    }
    if let Some(funnel) = shortfall.get("funnel").filter(|funnel| funnel.is_object()) {
        // Routing sends the message either as `detail` itself or, when it also
        // lists causes, as `detail.message`.
        if let Some(detail) = shortfall["detail"]
            .as_str()
            .or_else(|| shortfall["detail"]["message"].as_str())
            .filter(|detail| !detail.is_empty())
        {
            text.push_str(&format!("; {detail}"));
        }
        let stages = [
            "catalog",
            "scored",
            "operatorAdmitted",
            "callerAdmitted",
            "reachable",
            "capabilityEligible",
            "quotaEligible",
            "packageFit",
            "adequacyEligible",
            "distinctFamilies",
            "initiallyAdmitted",
        ];
        text.push_str(&format!(
            "; candidate funnel: {}",
            stages
                .iter()
                .filter_map(|stage| { Some(format!("{stage}={}", funnel.get(*stage)?.as_u64()?)) })
                .collect::<Vec<_>>()
                .join(" -> ")
        ));
    }
    if counts.is_empty() && !shortfall["funnel"].is_object() {
        text.push_str("; no cause histogram recorded");
    } else if !counts.is_empty() {
        let mut counts = counts.into_iter().collect::<Vec<_>>();
        counts.sort_by_key(|(reason, _)| cause_count_order(reason));
        text.push_str(&format!(
            "; causes: {}",
            counts
                .into_iter()
                .map(|(reason, count)| {
                    let reset = earliest_quota_reset
                        .filter(|_| reason == "quota_exhausted")
                        .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis);
                    match reset {
                        // The earliest time any quota-exhausted route gets its
                        // quota back, which is when a retry could first fill a seat.
                        Some(reset) => format!(
                            "{count} {reason} (earliest reset {})",
                            reset.format("%Y-%m-%d %H:%M:%S UTC")
                        ),
                        None => format!("{count} {reason}"),
                    }
                })
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !named_near_misses.is_empty() {
        text.push_str(&format!("; near-misses: {}", named_near_misses.join(", ")));
    }
    if actionable_near_miss_count > named_near_misses.len() {
        text.push_str(&format!(
            "; +{} more",
            actionable_near_miss_count - named_near_misses.len()
        ));
        if omitted.is_none() {
            text.push_str("; full list in the consult record");
        }
    }
    if !execution_counts.is_empty() {
        text.push_str(&format!(
            "; execution outcomes: {}",
            execution_counts
                .into_iter()
                .map(|(reason, count)| format!("{count} {reason}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
        if !execution_details.is_empty() {
            text.push_str(&format!(
                "; execution details: {}",
                execution_details.join(", ")
            ));
        }
    }
    Some(text)
}

pub fn panel_seating_summary(
    requested: Option<usize>,
    seated: Option<usize>,
    shortfall: Option<&Value>,
) -> PanelSeatingSummary {
    panel_seating_summary_with_delivery(requested, seated, shortfall, None, &BTreeMap::new())
}

pub fn panel_seating_summary_with_delivery(
    requested: Option<usize>,
    seated: Option<usize>,
    shortfall: Option<&Value>,
    delivered_verdict_seats: Option<usize>,
    successful_retries: &BTreeMap<String, (usize, String)>,
) -> PanelSeatingSummary {
    let initially_admitted = shortfall
        .and_then(|shortfall| shortfall["funnel"]["initiallyAdmitted"].as_u64())
        .map(|count| count as usize)
        .or(seated);
    let admitted_seated = seated;
    let seated = delivered_verdict_seats.or(seated);
    let shortfall_code = shortfall
        .and_then(|shortfall| shortfall.get("code"))
        .and_then(Value::as_str)
        .filter(|code| {
            *code != "size_reduced"
                || !requested
                    .zip(delivered_verdict_seats)
                    .is_some_and(|(requested, delivered)| delivered >= requested)
        })
        .map(str::to_string);
    let summary = match (requested, seated) {
        (Some(requested), Some(seated)) if seated < requested => format!(
            "panel={requested} requested, {seated} seated: {}",
            shortfall_code.as_deref().unwrap_or("size_reduced")
        ),
        (Some(_), Some(seated)) => format!("panel={seated} seated"),
        (Some(requested), None) => format!("panel={requested} requested, seated unknown"),
        (None, Some(seated)) => format!("panel={seated} seated, requested unknown"),
        (None, None) => "panel seating unknown".to_string(),
    };
    let shortfall_text = shortfall
        .and_then(|shortfall| {
            panel_shortfall_text_with_delivery(
                requested,
                admitted_seated,
                shortfall,
                delivered_verdict_seats,
                successful_retries,
            )
        })
        .or_else(|| {
            (requested.is_none() || seated.is_none()).then(|| {
                let requested = requested.map_or_else(|| "unknown".to_string(), |n| n.to_string());
                let seated = seated.map_or_else(|| "unknown".to_string(), |n| n.to_string());
                format!("requested {requested}, seated {seated}")
            })
        });
    PanelSeatingSummary {
        requested,
        seated,
        initially_admitted,
        shortfall_code,
        summary,
        shortfall_text,
    }
}

pub fn panel_seating_from_plan_and_round(
    plan: &Value,
    panel_json: Option<&str>,
    shortfall_json: Option<&str>,
) -> Option<PanelSeatingSummary> {
    let shortfall = shortfall_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let seated_from_panel = panel_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|panel| {
            panel
                .as_array()
                .map(|members| members.iter().filter(|member| !member.is_null()).count())
        });
    let seated = seated_from_panel.map(|seated| {
        shortfall
            .as_ref()
            .and_then(|value| value["seated"].as_u64())
            .map(|count| count as usize)
            .unwrap_or(seated)
    });
    if panel_json.is_none() && shortfall_json.is_none() {
        return None;
    }
    Some(panel_seating_summary(
        panel_requested_size(plan),
        seated,
        shortfall.as_ref(),
    ))
}

pub fn successful_member_retry_reasons(
    attempts: &[LlmAttemptRecord],
    verdicts: &[prefrontal_core::consult::MemberVerdictRecord],
) -> BTreeMap<String, (usize, String)> {
    let verdict_attempts = verdicts
        .iter()
        .filter_map(|verdict| {
            attempts.iter().find(|attempt| {
                attempt.attempt_id == verdict.attempt_id
                    && attempt.phase == ConsultPhase::Fanout
                    && attempt.round == verdict.round
                    && attempt.subject_key == verdict.member_key
            })
        })
        .collect::<Vec<_>>();

    attempts
        .iter()
        .filter(|attempt| attempt.phase == ConsultPhase::Fanout)
        .filter_map(|attempt| {
            let recovered_by = verdict_attempts
                .iter()
                .copied()
                .filter(|verdict_attempt| {
                    verdict_attempt.consult_id == attempt.consult_id
                        && verdict_attempt.round == attempt.round
                        && verdict_attempt.subject_key == attempt.subject_key
                        && verdict_attempt.attempt_n > attempt.attempt_n
                })
                .min_by_key(|verdict_attempt| verdict_attempt.attempt_n)?;
            let retry_count = attempts
                .iter()
                .filter(|retry| {
                    retry.phase == ConsultPhase::Fanout
                        && retry.consult_id == attempt.consult_id
                        && retry.round == attempt.round
                        && retry.subject_key == attempt.subject_key
                        && retry.attempt_n > attempt.attempt_n
                        && retry.attempt_n <= recovered_by.attempt_n
                        && (retry.sent_at.is_some() || retry.attempt_id == recovered_by.attempt_id)
                })
                .count();
            if retry_count == 0 {
                return None;
            }
            let error = attempt
                .error_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
            let reason = attempt_error_label(error.as_ref())
                .unwrap_or_else(|| attempt.state.token().to_string());
            Some((attempt.attempt_id.clone(), (retry_count, reason)))
        })
        .collect()
}

pub fn successful_retry_label(retry_count: usize) -> String {
    if retry_count == 1 {
        "retried once".to_string()
    } else {
        format!("retried {retry_count} times")
    }
}

pub fn delivered_verdict_seat_count(
    verdicts: &[prefrontal_core::consult::MemberVerdictRecord],
) -> usize {
    verdicts
        .iter()
        .filter_map(|verdict| member_slot(&verdict.member_key))
        .collect::<BTreeSet<_>>()
        .len()
}

pub fn missing_model_review_reason(model: &str, code: &str) -> String {
    match code {
        "provider_refused" => format!("{model} refused the request."),
        "account_limit_exhausted"
        | "quota_exhausted"
        | "provider_quota_error"
        | "billing_exhausted"
        | "insufficient_quota" => format!("{model} was out of quota."),
        "unavailable"
        | "not_available"
        | "excluded"
        | "excluded_by_operator"
        | "deprecated_upstream"
        | "missing_fact"
        | "routing_refused"
        | "no_replacement_available"
        | "route_unavailable_until"
        | "access_terminated_error" => {
            format!("{model} was unavailable.")
        }
        _ => format!("{model} failed: {code}."),
    }
}

pub struct ConsultReviewDelivery {
    pub planned: usize,
    pub seats: BTreeSet<usize>,
    pub models: BTreeSet<String>,
    pub model_reasons: Vec<String>,
    pub unfilled: usize,
}

pub fn panel_selection_review_reason(
    round_zero: Option<&PanelRoundRecord>,
    planned: usize,
) -> Option<String> {
    let round = round_zero?;
    let shortfall: Value = serde_json::from_str(round.shortfall_json.as_deref()?).ok()?;
    let code = shortfall["code"].as_str().filter(|code| !code.is_empty())?;
    let requested = shortfall["requested"]
        .as_u64()
        .map(|count| count as usize)
        .unwrap_or(planned);
    let seated = shortfall["seated"]
        .as_u64()
        .map(|count| count as usize)
        .or_else(|| {
            serde_json::from_str::<Vec<Option<Value>>>(&round.panel_json)
                .ok()
                .map(|panel| panel.iter().flatten().count())
        });
    let Some(seated) = seated else {
        return Some(format!("No model ran: routing refused the panel ({code})."));
    };
    // Routing can add shortfall codes without changing the consumer. An
    // unfamiliar code is named as recorded rather than replaced with a guess.
    Some(match code {
        "diversity_unmeetable" => format!("No model ran: routing found only {seated} of the {requested} planned models from different model families, so it refused the panel."),
        "package_unmeetable" => format!("No model ran: only {seated} of the {requested} planned models can hold this consult's evidence, so routing refused the panel. Send less evidence or narrower line ranges."),
        "floor_unmeetable" => format!("No model ran: only {seated} of the {requested} planned models meet this panel's quality floor right now, so routing refused the panel. Waiting helps only if walled models return; a model below the floor stays below it."),
        "size_reduced" => format!("No model ran: routing could seat only {seated} of the {requested} planned models, fewer than this panel needs."),
        other => format!("No model ran: routing refused the panel ({other}) after seating {seated} of the {requested} planned models."),
    })
}

pub fn consult_review_delivery(
    snapshot: &ConsultSnapshot,
    round_zero: Option<&PanelRoundRecord>,
    terminal_reason: &str,
) -> Option<ConsultReviewDelivery> {
    let planned = panel_requested_size(&serde_json::to_value(executed_plan(snapshot).ok()?).ok()?)?;
    let delivered = snapshot
        .member_verdicts
        .iter()
        .filter_map(|verdict| member_slot(&verdict.member_key))
        .collect::<BTreeSet<_>>();
    let models = snapshot
        .member_verdicts
        .iter()
        .filter(|verdict| member_slot(&verdict.member_key).is_some())
        .filter_map(|verdict| {
            verdict
                .member_key
                .split_once(':')
                .map(|(_, model)| model.to_string())
        })
        .collect();
    let rounds = [round_zero, snapshot.panel_round.as_ref()];
    let causes = rounds
        .iter()
        .flatten()
        .flat_map(|round| {
            crate::consult::panel_seating::causes(&crate::consult::panel_seating::input(
                &snapshot.consult.consult_id,
                round,
            ))
        })
        .collect::<Vec<_>>();
    let panels = rounds
        .iter()
        .flatten()
        .filter_map(|round| {
            serde_json::from_str::<Vec<Option<PanelMember>>>(&round.panel_json).ok()
        })
        .collect::<Vec<_>>();
    let mut reasons = Vec::new();
    if delivered.is_empty()
        && !snapshot.attempts.iter().any(|attempt| {
            attempt.phase == ConsultPhase::Fanout && member_slot(&attempt.subject_key).is_some()
        })
    {
        reasons.extend(panel_selection_review_reason(round_zero, planned));
    }
    let mut unfilled = 0;
    for slot in (0..planned).filter(|slot| !delivered.contains(slot)) {
        let attempts = snapshot
            .attempts
            .iter()
            .filter(|attempt| {
                attempt.phase == ConsultPhase::Fanout
                    && member_slot(&attempt.subject_key) == Some(slot)
            })
            .collect::<Vec<_>>();
        let latest_round = attempts.iter().map(|attempt| attempt.round).max();
        let attempts = attempts
            .into_iter()
            .filter(|attempt| Some(attempt.round) == latest_round)
            .collect::<Vec<_>>();
        if let Some(attempt) = leaf_slot_attempt(&attempts) {
            let error = attempt
                .error_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .unwrap_or(Value::Null);
            let outer = error["code"].as_str();
            let code = if outer == Some("provider_refused") {
                "provider_refused"
            } else {
                error["provider"]["provider_code"]
                    .as_str()
                    .or_else(|| error["provider_code"].as_str())
                    .or(outer)
                    .unwrap_or(attempt.state.token())
            };
            if let Some((_, model)) = attempt.subject_key.split_once(':') {
                reasons.push(missing_model_review_reason(model, code));
                continue;
            }
        }
        let frozen_member = panels
            .iter()
            .rev()
            .find_map(|panel| panel.get(slot).and_then(Option::as_ref));
        if attempts.is_empty() {
            if let Some(member) = frozen_member {
                reasons.push(format!("{} was chosen but never ran.", member.route_key));
                continue;
            }
        }
        // Admission rejections describe catalog candidates, not planned seats.
        // Only a slot-specific cause or a frozen panel member identifies a missing model.
        let slot_key = format!("slot{slot}");
        let cause = causes.iter().rev().find(|cause| cause["slot"] == slot_key);
        if let Some(model) = cause.and_then(|cause| cause["model"].as_str()) {
            let cause = cause.unwrap();
            let reason = cause["reason"].as_str().unwrap_or("unavailable");
            let code = if reason == "member_died" {
                cause["detail"].as_str().unwrap_or(reason)
            } else {
                reason
            };
            reasons.push(missing_model_review_reason(model, code));
        } else if let Some(member) = frozen_member {
            reasons.push(missing_model_review_reason(
                &member.route_key,
                terminal_reason,
            ));
        } else {
            unfilled += 1;
        }
    }
    Some(ConsultReviewDelivery {
        planned,
        seats: delivered,
        models,
        model_reasons: reasons,
        unfilled,
    })
}

pub fn unfilled_review_reason(unfilled: usize) -> Option<String> {
    match unfilled {
        0 => None,
        1 => Some("1 planned seat could not be filled with an available model.".to_string()),
        n => Some(format!(
            "{n} planned seats could not be filled with an available model."
        )),
    }
}

pub fn consult_review_shortfall(
    snapshot: &ConsultSnapshot,
    round_zero: Option<&PanelRoundRecord>,
    terminal_reason: &str,
) -> Option<String> {
    let delivery = consult_review_delivery(snapshot, round_zero, terminal_reason)?;
    let planned = delivery.planned;
    let n = delivery.seats.len();
    if n >= planned {
        return None;
    }
    let mut reasons = delivery.model_reasons;
    reasons.extend(unfilled_review_reason(delivery.unfilled));
    reasons.extend(partial_delivery_label(super::drive::partial_attempts(
        snapshot,
    )));
    if n == 1 {
        reasons.push("This is one model's view, not a panel's.".to_string());
    }
    Some(format!(
        "Reviewed by {n} of {planned} planned models. {}",
        reasons.join(" ")
    ))
}

fn partial_delivery_label<'a>(
    attempts: impl IntoIterator<Item = &'a LlmAttemptRecord>,
) -> Option<String> {
    let members = attempts
        .into_iter()
        .map(|attempt| attempt.subject_key.as_str())
        .collect::<BTreeSet<_>>();
    (!members.is_empty()).then(|| {
        let members = members.into_iter().collect::<Vec<_>>().join(", ");
        format!("Partial answers from {members}: these seats stopped before they submitted and delivered only the claims they had recorded.")
    })
}

pub fn partition_review_shortfall(parts: &[ConsultReviewDelivery]) -> Option<String> {
    let p = parts.len();
    let k = parts.iter().filter(|part| !part.seats.is_empty()).count();
    let planned: usize = parts.iter().map(|part| part.planned).sum();
    // Slots are local to a child panel; repeated rounds are not additional reviews.
    let seats: usize = parts.iter().map(|part| part.seats.len()).sum();
    if k == p && seats >= planned {
        return None;
    }
    let models = parts
        .iter()
        .flat_map(|part| part.models.iter())
        .collect::<BTreeSet<_>>()
        .len();
    let parts_noun = if p == 1 { "part" } else { "parts" };
    let mut line = if k == 0 {
        format!("Reviewed in 0 of {p} {parts_noun}. No planned seat gave a verdict.")
    } else {
        let noun = if models == 1 { "model" } else { "models" };
        format!("Reviewed in {k} of {p} {parts_noun} by {models} {noun}. {seats} of {planned} planned seats gave a verdict.")
    };
    for unfilled in [false, true] {
        let mut counts = BTreeMap::<String, usize>::new();
        for part in parts {
            let reasons = if unfilled {
                unfilled_review_reason(part.unfilled)
                    .into_iter()
                    .collect::<BTreeSet<_>>()
            } else {
                part.model_reasons.iter().cloned().collect()
            };
            for reason in reasons {
                *counts.entry(reason).or_default() += 1;
            }
        }
        for (reason, count) in counts {
            line.push(' ');
            if count > 1 {
                line.push_str(&format!(
                    "{} ({count} parts).",
                    reason.trim_end_matches('.')
                ));
            } else {
                line.push_str(&reason);
            }
        }
    }
    if models == 1 {
        line.push_str(" This is one model's view, not a panel's.");
    }
    Some(line)
}

pub fn consult_review_prefix(result: &Value) -> String {
    result["header"]["reviewShortfall"]
        .as_str()
        .map(|line| format!("{line}\n"))
        .unwrap_or_default()
}

pub fn panel_seating_from_snapshot_round(
    snapshot: &ConsultSnapshot,
    round_zero: Option<&PanelRoundRecord>,
    delivered_verdicts: Option<&[prefrontal_core::consult::MemberVerdictRecord]>,
) -> Option<PanelSeatingSummary> {
    let round_zero = round_zero?;
    panel_seating_from_round(
        snapshot.plan_view.as_ref(),
        &round_zero.panel_json,
        round_zero.shortfall_json.as_deref(),
        round_zero.selection_meta_json.as_deref(),
        Some(snapshot),
        delivered_verdicts,
    )
}

pub(crate) fn panel_seating_from_spec_status(
    panel: &prefrontal_core_store::spec_status::SpecStatusPanel,
) -> Option<PanelSeatingSummary> {
    panel_seating_from_round(
        panel.plan_view.as_ref(),
        &panel.panel_json,
        panel.shortfall_json.as_deref(),
        panel.selection_meta_json.as_deref(),
        None,
        None,
    )
}

fn panel_seating_from_round(
    plan_view: Option<&ConsultPlanView>,
    panel_json: &str,
    shortfall_json: Option<&str>,
    selection_meta_json: Option<&str>,
    snapshot: Option<&ConsultSnapshot>,
    delivered_verdicts: Option<&[prefrontal_core::consult::MemberVerdictRecord]>,
) -> Option<PanelSeatingSummary> {
    // This is display-only data. Keep a failed plan decode from becoming a
    // fabricated requested count while still showing any readable panel slots.
    let plan = executed_plan_from_view(plan_view)
        .ok()
        .and_then(|plan| serde_json::to_value(plan).ok())
        .unwrap_or(Value::Null);
    let base = panel_seating_from_plan_and_round(&plan, Some(panel_json), shortfall_json)?;
    let mut shortfall = shortfall_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let partials = snapshot
        .into_iter()
        .flat_map(super::drive::partial_attempts)
        .collect::<Vec<_>>();
    if let Some(causes) = shortfall
        .as_mut()
        .and_then(|row| row.get_mut("causes"))
        .and_then(Value::as_array_mut)
    {
        // The attempt still failed, but a seat that delivered a partial is not
        // missing from the review. Leave the persisted execution causes intact.
        causes.retain(|cause| {
            !partials
                .iter()
                .any(|attempt| cause["attemptId"] == attempt.attempt_id.as_str())
        });
    }
    let selection_funnel = selection_meta_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|meta| meta.get("funnel").cloned());
    if let Some(shortfall) = shortfall.as_mut().and_then(Value::as_object_mut) {
        if let Some(funnel) = selection_funnel.as_ref() {
            shortfall.entry("funnel").or_insert_with(|| funnel.clone());
        }
    }
    let seated = base.seated;
    // Before fanout starts, the count is admitted seats; after a seat attempt,
    // count the seats that actually produced a verdict.
    let delivery = snapshot.zip(delivered_verdicts).filter(|(snapshot, _)| {
        snapshot
            .attempts
            .iter()
            .any(|attempt| attempt.phase == ConsultPhase::Fanout)
    });
    let (delivered_seats, successful_retries) = delivery.map_or_else(
        || (None, BTreeMap::new()),
        |(snapshot, verdicts)| {
            (
                Some(delivered_verdict_seat_count(verdicts)),
                successful_member_retry_reasons(&snapshot.attempts, verdicts),
            )
        },
    );
    let mut seating = panel_seating_summary_with_delivery(
        panel_requested_size(&plan),
        seated,
        shortfall.as_ref(),
        delivered_seats,
        &successful_retries,
    );
    if let Some(label) = partial_delivery_label(partials) {
        seating.summary.push_str(&format!("; {label}"));
        if let Some(text) = &mut seating.shortfall_text {
            text.push_str(&format!("; {label}"));
        }
    }
    seating.initially_admitted = selection_funnel
        .as_ref()
        .and_then(|funnel| funnel["initiallyAdmitted"].as_u64())
        .map(|count| count as usize)
        .or(seating.initially_admitted);
    let replacements = package_replacement_text(selection_meta_json);
    if !replacements.is_empty() {
        seating.summary.push_str(&format!("; {replacements}"));
    }
    Some(seating)
}

pub fn package_replacement_text(raw: Option<&str>) -> String {
    let Some(meta) = raw.and_then(|raw| serde_json::from_str::<Value>(raw).ok()) else {
        return String::new();
    };
    meta["replacements"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|replacement| {
            Some(format!(
                "{} -> {} ({})",
                replacement["replacedRouteKey"].as_str()?,
                replacement["replacementRouteKey"].as_str()?,
                replacement["reason"].as_str()?
            ))
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// Prepare a retry of a panel seat round for a fresh Broca session. A round that
/// was sent as the next turn of its seat's session failed there (Broca refused the
/// send, the session was gone, or the run ended without an answer); its retry, on the
/// same route or a rerouted one, starts a new session with the round's whole
/// append-only prompt and the session's system text and tools, never the short turn
/// alone. Returns the retry's registry context, its prompt layout saying so.
pub fn seat_retry_in_fresh_session(
    predecessor: &LlmAttemptRecord,
    payload: &mut Value,
    registry_context_json: Option<String>,
) -> Option<String> {
    if !crate::consult::seat_prompt::restore_fresh_session_form(payload) {
        return registry_context_json;
    }
    let cause = attempt_error_code(predecessor).unwrap_or_else(|| "unknown".to_string());
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] seat_session consult={} round={} subject={} session=fresh rule=continued_session_failed cause={cause} predecessor={}",
        predecessor.consult_id, predecessor.round, predecessor.subject_key, predecessor.attempt_id
    );
    crate::consult::seat_prompt::fresh_session_registry_context(
        registry_context_json,
        "continued_session_failed",
    )
}

pub fn requested_plan(snapshot: &ConsultSnapshot) -> Result<ClassifiedPlan, ManagerOpError> {
    let view = snapshot
        .plan_view
        .as_ref()
        .ok_or_else(|| ManagerOpError::corrupt("consult has no typed plan view"))?;
    let mut plan: ClassifiedPlan = serde_json::from_value(view.requested_plan().clone())
        .map_err(|error| ManagerOpError::corrupt(format!("requested consult plan: {error}")))?;
    let prompt: Value = serde_json::from_str(&snapshot.consult.prompt_json)
        .map_err(|error| ManagerOpError::corrupt(format!("consult prompt envelope: {error}")))?;
    if let Some(override_value) = prompt
        .get("panelSpecOverride")
        .filter(|value| !value.is_null())
    {
        let policy_size = plan.panel_spec.size;
        let policy_floor = plan.panel_spec.iq_floor;
        plan.panel_spec = serde_json::from_value(override_value.clone()).map_err(|error| {
            ManagerOpError::corrupt(format!("consult panel spec override: {error}"))
        })?;
        if view.class_policy_applied() {
            plan.panel_spec.size = policy_size;
            plan.panel_spec.iq_floor = policy_floor;
        }
    }
    Ok(plan)
}

pub fn executed_plan(snapshot: &ConsultSnapshot) -> Result<ClassifiedPlan, ManagerOpError> {
    executed_plan_from_view(snapshot.plan_view.as_ref())
}

fn executed_plan_from_view(
    view: Option<&ConsultPlanView>,
) -> Result<ClassifiedPlan, ManagerOpError> {
    let value = view
        .and_then(|view| view.executed_plan())
        .cloned()
        .ok_or_else(|| {
            ManagerOpError::corrupt("settled consult classification has no executable plan")
        })?;
    serde_json::from_value(value)
        .map_err(|error| ManagerOpError::corrupt(format!("executable consult plan: {error}")))
}

/// Whether a seated consult is a panel of one. Routing's policy width on the
/// consult's own round-zero record decides: a width-1 policy is a panel of one,
/// any wider policy is not, however many seats were actually filled and
/// whatever size the classifier asked for. Only a record without a width
/// (seated before routing recorded one, or not seated yet) falls back to the
/// plan view's `requestedPanelOfOne`.
pub fn frozen_panel_of_one(
    snapshot: &ConsultSnapshot,
    round_zero: Option<&PanelRoundRecord>,
) -> Result<bool, ManagerOpError> {
    if let Some(width) = round_zero_policy_width(round_zero)? {
        return Ok(width == 1);
    }
    snapshot
        .plan_view
        .as_ref()
        .map(|view| view.frozen_panel_of_one())
        .ok_or_else(|| ManagerOpError::corrupt("consult has no typed plan view"))
}

/// The policy width routing recorded on a round-zero panel, if the record has one.
pub fn round_zero_policy_width(
    round_zero: Option<&PanelRoundRecord>,
) -> Result<Option<usize>, ManagerOpError> {
    prefrontal_core::consult::plan_view::seated_policy_width_json(
        round_zero.and_then(|round| round.selection_meta_json.as_deref()),
    )
    .map_err(ManagerOpError::corrupt)
}

/// Which class-policy phase (topK or extra) filled `slot`, read from that
/// slot's entry in `policy.seats` on a stored panel record. A slot with no
/// recorded reason (a record stored before routing recorded seat reasons) is
/// treated as a topK seat.
pub fn seat_phase(
    selection_meta_json: Option<&str>,
    slot: usize,
) -> prefrontal_base::routing_wire::PanelPhase {
    selection_meta_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|meta| {
            meta["seats"]
                .as_array()?
                .iter()
                .find(|seat| seat["slot"].as_u64() == Some(slot as u64))
                .and_then(|seat| serde_json::from_value(seat["reason"].clone()).ok())
        })
        .unwrap_or_default()
}

pub fn panel_phase_label(phase: prefrontal_base::routing_wire::PanelPhase) -> &'static str {
    match phase {
        prefrontal_base::routing_wire::PanelPhase::TopK => "topK",
        prefrontal_base::routing_wire::PanelPhase::Extra => "extra",
    }
}

/// The stored spares of one phase, in the order routing ranked or drew them.
/// Entries stored without a phase are topK spares.
pub fn phase_spares(
    runner_up_json: &str,
    phase: prefrontal_base::routing_wire::PanelPhase,
) -> Result<Vec<PanelMember>, String> {
    let spares: Vec<prefrontal_base::routing_cooldown::PanelSpare> =
        serde_json::from_str(runner_up_json).map_err(|error| format!("runner-up row: {error}"))?;
    Ok(spares
        .into_iter()
        .filter(|spare| spare.phase == phase)
        .map(|spare| spare.member)
        .collect())
}

/// Every route this consult has used: seated in any panel round, or sent a
/// fanout attempt (alive, replied, dead or tried as a replacement). Each
/// route's capacity key is included too, so another variant of a used model
/// does not count as a new member. A vacated seat never takes a used route,
/// so a dead model is never reseated.
pub fn consult_used_routes(
    snapshot: &ConsultSnapshot,
    panel_rounds: &[PanelRoundRecord],
) -> BTreeSet<String> {
    let seated = panel_rounds
        .iter()
        .chain(snapshot.panel_round.as_ref())
        .filter_map(|round| {
            serde_json::from_str::<Vec<Option<PanelMember>>>(&round.panel_json).ok()
        })
        .flatten()
        .flatten()
        .map(|member| member.route_key);
    let tried = snapshot
        .attempts
        .iter()
        .filter(|attempt| attempt.phase == ConsultPhase::Fanout)
        .filter_map(|attempt| {
            attempt
                .subject_key
                .split_once(':')
                .map(|(_, route)| route.to_string())
        });
    let mut used = BTreeSet::new();
    for route in seated.chain(tried) {
        used.extend(capacity_from_route_key(&route));
        used.insert(route);
    }
    used
}

/// Whether `route_key`, or the model it is a variant of, is in `used`.
pub fn route_is_used(used: &BTreeSet<String>, route_key: &str) -> bool {
    used.contains(route_key)
        || capacity_from_route_key(route_key).is_some_and(|capacity| used.contains(&capacity))
}

/// Whether a stored spare may fill a vacated seat: its route is unused in
/// this consult and its family is not already seated. A spare without a
/// family label (only possible on records stored before policies dropped
/// unlabeled models) is not blocked by the family rule.
pub fn spare_may_fill_seat(
    spare: &PanelMember,
    used: &BTreeSet<String>,
    seated_families: &BTreeSet<String>,
) -> bool {
    !route_is_used(used, &spare.route_key)
        && spare
            .family
            .as_deref()
            .is_none_or(|family| !seated_families.contains(family))
}

pub fn qualify_executable_plan(snapshot: &ConsultSnapshot) -> Result<String, ManagerOpError> {
    if snapshot.consult.role != ConsultRole::Standalone
        || snapshot.consult.phase != LifecyclePhase::Classify
    {
        return Err(ManagerOpError::corrupt(
            "executable plan qualification requires a standalone classify consult",
        ));
    }
    let mut requested = requested_plan(snapshot)?;

    let class = normalized_panel_class(&requested.class);
    let default_size = match class {
        "AUDIT" => 5,
        "DIAGNOSE" => 2,
        "DESIGN_REVIEW" | "EVALUATE" => 3,
        "EXPLAIN" => 1,
        "SPEC" => 4,
        _ => unreachable!("normalized class is closed"),
    };
    let normalized_size = requested
        .panel_spec
        .size
        .unwrap_or(default_size)
        .clamp(1, 8);
    requested.panel_spec.size = Some(normalized_size);
    requested.panel_spec.iq_floor = Some(requested.panel_spec.iq_floor.unwrap_or(0.0));
    requested.panel_spec.diversity = Some(requested.panel_spec.diversity.clone().unwrap_or_else(
        || match class {
            "AUDIT" | "DESIGN_REVIEW" | "EVALUATE" => "family".to_string(),
            "DIAGNOSE" | "EXPLAIN" => "none".to_string(),
            "SPEC" => "family".to_string(),
            _ => unreachable!("normalized class is closed"),
        },
    ));
    requested.panel_spec.class = Some(class.to_string());

    let requested_panel_of_one = normalized_size == 1;
    let mut executed = requested.clone();
    let mut clamps = Vec::new();
    apply_execution_clamps(&mut executed, &mut clamps);
    serde_json::to_string(&json!({
        "requestedPlan": requested,
        "executedPlan": executed,
        "requestedPanelOfOne": requested_panel_of_one,
        "clamps": clamps,
    }))
    .map_err(|error| ManagerOpError::corrupt(error.to_string()))
}

pub fn normalized_panel_class(class: &str) -> &str {
    match class {
        // SPEC must survive normalization: collapsing it to EVALUATE would make
        // spec consults look up roster["evaluate"], find nothing, and silently
        // fall back to a single seat instead of the requested panel.
        "AUDIT" | "DESIGN_REVIEW" | "EVALUATE" | "DIAGNOSE" | "EXPLAIN" | "SPEC" => class,
        _ => "EVALUATE",
    }
}
