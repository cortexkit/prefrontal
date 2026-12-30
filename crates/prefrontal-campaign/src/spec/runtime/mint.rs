//! Spec mint.

use super::aggregator_admission::{
    AdmittedSpecAggregator, InheritedAggregatorLeg, AGGREGATOR_CREDIT_PARK_SCOPE,
};
use super::*;
use crate::campaign::default_branch::is_unnamed_integration_ref;
use crate::consult::drive_diagnostics::{MintProgress, MintStep};
use crate::consult::runtime::AdmittedSynthesizerPin;
use crate::spec::slice_evidence::CitationFailure;
pub use prefrontal_core::campaign::spec::SLICE_PLAN_CAP_REGRESSED;
use prefrontal_core::campaign::SpecRefireParkAsk;

#[cfg(test)]
#[path = "mint_fence_tests.rs"]
mod mint_fence_tests;

impl CampaignService {
    /// Failed campaigns cannot ask for an owner answer; their explicit mint-only
    /// refire authorizes planning from the stored spec document. Other sources
    /// need completed validation-only review, a pause for a citation correction,
    /// or a compatible recorded owner decision.
    pub fn spec_mint_only_source_authorized(
        &self,
        ports: &dyn CampaignPorts,
        source_id: &str,
    ) -> Result<bool, ManagerOpError> {
        let mut id = source_id.to_string();
        let mut seen = BTreeSet::new();
        loop {
            if !seen.insert(id.clone()) {
                return Err(ManagerOpError::corrupt(format!(
                    "spec refire lineage for {source_id} contains a cycle at {id}"
                )));
            }
            let source = ports
                .store()
                .get_campaign(&id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!("spec refire lineage is missing campaign {id}"))
                })?;
            let answer = ports
                .store()
                .latest_spec_decision(&id, SpecDecisionKind::OwnerAnswer)
                .map_err(ManagerOpError::store)?;
            let preserves_park = |park: SpecRefireParkAsk, ask: &AskRequest| {
                (park.parks(source.phase, &ask.request_id, &id) && ask.canceled_at.is_none())
                    || (source.phase == CampaignPhase::Superseded
                        && ask.canceled_at == Some(source.updated_at))
            };
            let detail_parked =
                AskStore::get(ports.store().as_ref(), &spec_missing_detail_ask_id(&id))
                    .map_err(|error| ManagerOpError::store(error.to_string()))?
                    .as_ref()
                    .is_some_and(|ask| preserves_park(SpecRefireParkAsk::FindingDetail, ask));
            if detail_parked {
                let snapshot = ports
                    .store()
                    .get_consult_snapshot(&id)
                    .map_err(ManagerOpError::store)?
                    .ok_or_else(|| {
                        ManagerOpError::corrupt("missing-detail source consult is missing")
                    })?;
                if !self
                    .spec_mint_missing_details(ports, &snapshot)?
                    .blocking
                    .is_empty()
                {
                    return Err(ManagerOpError::invalid(
                        format!("missing finding detail requires a rounds refire; mint-only cannot repair the review. Call work(action=\"spec\", id=\"{id}\", prompt=\"---\\nrounds: 1\\n---\\n<chair rulings>\")"),
                    ));
                }
            }
            let citation_parked =
                AskStore::get(ports.store().as_ref(), &mint_citation_park_ask_id(&id))
                    .map_err(|error| ManagerOpError::store(error.to_string()))?
                    .as_ref()
                    .is_some_and(|ask| preserves_park(SpecRefireParkAsk::SlicePlanRejected, ask));
            if source.phase == CampaignPhase::Failed {
                spec_refire_source_document(&source)?;
                return Ok(true);
            }
            if self.spec_source_is_validation_only_settled(ports, &source)?
                || citation_parked
                || detail_parked
                || answer.as_ref().is_some_and(spec_mint_only_owner_decision)
            {
                return Ok(true);
            }
            // Credit stopped an authorized leg before it could send. The owner
            // can refire to generate slices from the same stored spec document.
            for park in [
                SpecRefireParkAsk::AggregatorCredit,
                SpecRefireParkAsk::RulingApplication,
            ] {
                let ask_id = park.request_id(&id);
                if (park.parks(source.phase, &ask_id, &id)
                    || source.phase == CampaignPhase::Superseded)
                    && AskStore::get(ports.store().as_ref(), &ask_id)
                        .map_err(|error| ManagerOpError::store(error.to_string()))?
                        .is_some_and(|ask| {
                            ask.scope.as_deref() == Some(AGGREGATOR_CREDIT_PARK_SCOPE)
                                && if source.phase == CampaignPhase::Superseded {
                                    ask.canceled_at == Some(source.updated_at)
                                } else {
                                    ask.canceled_at.is_none()
                                }
                        })
                {
                    return Ok(true);
                }
            }
            if answer.is_some()
                || !ports
                    .store()
                    .spec_canceled_before_first_round(&id)
                    .map_err(ManagerOpError::store)?
            {
                return Ok(false);
            }
            let Some(parent) = source.refired_from else {
                return Ok(false);
            };
            id = parent;
        }
    }

    /// Find the nearest stored aggregator provider/model in the document's ancestry.
    /// A refire canceled before review may have no aggregator attempt of its own;
    /// reuse an ancestor's recorded model and reasoning variant. `None` when no
    /// campaign in the lineage ever ran an aggregator (for example, round 0 never
    /// ran because routing refused a pin); the mint-only leg then selects a route
    /// selects a route the way a first fire does.
    pub fn spec_mint_only_source_route(
        &self,
        ports: &dyn CampaignPorts,
        source_id: &str,
    ) -> Result<Option<(String, Value)>, ManagerOpError> {
        let mut id = source_id.to_string();
        let mut seen = BTreeSet::new();
        loop {
            if !seen.insert(id.clone()) {
                return Err(ManagerOpError::corrupt(format!(
                    "spec refire lineage for {source_id} contains a cycle at {id}"
                )));
            }
            let source = ports
                .store()
                .get_consult_snapshot(&id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!("mint-only source consult {id} is missing"))
                })?;
            for aggregator in source
                .attempts
                .iter()
                .rev()
                .filter(|attempt| attempt.phase == ConsultPhase::Merge)
            {
                let payload_json = ports
                    .store()
                    .get_llm_attempt_payload(&aggregator.attempt_id)
                    .map_err(ManagerOpError::store)?;
                let route_key = frozen_attempt_route_key(aggregator).or_else(|| {
                    payload_json
                        .as_deref()
                        .and_then(frozen_attempt_route_key_from_payload)
                });
                if let Some(route_key) = route_key {
                    split_route_key(&route_key)?;
                    let payload = payload_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
                    let params = spec_mint_only_variant_from_source(payload.as_ref());
                    return Ok(Some((route_key, params)));
                }
            }
            let campaign = ports
                .store()
                .get_campaign(&id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!("mint-only source campaign {id} is missing"))
                })?;
            let Some(parent) = campaign.refired_from else {
                return Ok(None);
            };
            id = parent;
        }
    }

    /// The aggregator route a mint-only refire froze on one of its own legs.
    /// Later legs reuse this route when the source lineage had no frozen route or
    /// the first leg had to move to a new login.
    pub fn spec_mint_only_own_frozen_route(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Option<(String, Value)>, ManagerOpError> {
        for attempt in snapshot
            .attempts
            .iter()
            .rev()
            .filter(|attempt| attempt.phase == ConsultPhase::Merge)
        {
            let payload_json = ports
                .store()
                .get_llm_attempt_payload(&attempt.attempt_id)
                .map_err(ManagerOpError::store)?;
            let route_key = frozen_attempt_route_key(attempt).or_else(|| {
                payload_json
                    .as_deref()
                    .and_then(frozen_attempt_route_key_from_payload)
            });
            if let Some(route_key) = route_key {
                split_route_key(&route_key)?;
                let payload = payload_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
                let params = spec_mint_only_variant_from_source(payload.as_ref());
                return Ok(Some((route_key, params)));
            }
        }
        Ok(None)
    }

    /// Select an aggregator route for a mint-only refire whose lineage never froze
    /// one, the way a first fire selects it: the round-0 panel request
    /// (`route.select_panel` with the consult's plan, available models,
    /// exclusions and package size), then the synthesizer pin routing returns
    /// with that selection (or the consult's configured pin), else the first
    /// seated member. No panel round is recorded, because a mint-only refire runs
    /// no panel. Returns the route key and its variant; the caller admits the
    /// route like any stored mint-only route, and the attempt prepared on it
    /// records it as the refire's frozen aggregator route.
    pub async fn select_spec_mint_only_route(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<(String, Value), ManagerOpError> {
        let executed = executed_plan(snapshot)?;
        let (mut input, _) = self.round_zero_select_input(snapshot, &executed)?;
        input.package_tokens = Some(self.consult_seating_package_tokens(ports, snapshot).await?);
        let mut selection = self
            .ctx
            .route_cooldown_recorder
            .select_panel(input)
            .await
            .map_err(|message| {
                if snapshot
                    .attempts
                    .iter()
                    .any(|attempt| attempt.phase == ConsultPhase::Merge)
                {
                    ManagerOpError::executor(message)
                } else {
                    crate::consult::runtime::fresh_selection_error(message)
                }
            })?;
        selection.adopt_routed_seat_variants();
        let pin = match selection
            .policy
            .as_ref()
            .and_then(synthesizer_pin_from_selection_policy)
        {
            Some(frozen) => frozen,
            None => synthesizer_pin_from_config(snapshot.consult.effective_config_json.as_deref()),
        };
        if let Some(pin) = pin {
            let params = pin
                .variant
                .as_deref()
                .map(|variant| json!({"variant": variant}))
                .unwrap_or_else(|| json!({}));
            return Ok((pin.model, params));
        }
        let member = selection.members.into_iter().next().ok_or_else(|| {
            if let Some(error) = crate::consult::runtime::panel_model_wait_error(selection.shortfall.as_ref()) {
                return ManagerOpError::executor(error);
            }
            let shortfall = selection.shortfall.as_ref().map(Value::to_string).unwrap_or_else(|| "none".to_string());
            ManagerOpError::executor(format!(
                "mint-only refire {} found no frozen aggregator route in its lineage, and routing seated no model to select one (shortfall: {shortfall})",
                snapshot.consult.consult_id
            ))
        })?;
        split_route_key(&member.route_key)?;
        let params = member
            .prompt_params
            .get("variant")
            .and_then(Value::as_str)
            .map(|variant| json!({"variant": variant}))
            .unwrap_or_else(|| json!({}));
        Ok((member.route_key, params))
    }

    /// Ruling application and slice planning use the same stored provider/model
    /// checked before the mint-only refire started, unless the ruling pass moved
    /// to another account after a credit refusal. When the lineage froze no
    /// route, they use the route the refire's first leg selected and froze; only
    /// the first leg of such a refire asks routing to select one.
    pub async fn spec_mint_only_route(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<(String, Value), ManagerOpError> {
        let last_ruling_attempt = snapshot
            .attempts
            .iter()
            .filter(|attempt| {
                attempt.phase == ConsultPhase::Merge
                    && attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT
            })
            .map(|attempt| attempt.attempt_n)
            .max()
            .unwrap_or_default();
        // After a credit retry, re-admit the route it froze instead of sending
        // the next leg back to the source campaign's spent account.
        if snapshot.attempts.iter().any(|attempt| {
            attempt.phase == ConsultPhase::Merge
                && attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT
                && attempt.attempt_n < last_ruling_attempt
                && super::ruling_application::spec_ruling_application_credit_failure(attempt)
        }) {
            if let Some(route) = self.spec_mint_only_own_frozen_route(ports, snapshot)? {
                return Ok(route);
            }
        }
        let source_id = refired_from_from_prompt(&snapshot.consult.prompt_json)
            .ok_or_else(|| ManagerOpError::corrupt("mint-only refire lost its source campaign"))?;
        let source = self.spec_mint_only_source_route(ports, &source_id)?;
        let own = self.spec_mint_only_own_frozen_route(ports, snapshot)?;
        // A ruling pass may already have moved at admission, before it could
        // record a failed attempt on the source's login.
        match (source, own) {
            (Some(source), Some(own)) if own.0 != source.0 => return Ok(own),
            (Some(route), _) | (None, Some(route)) => return Ok(route),
            (None, None) => {}
        }
        self.select_spec_mint_only_route(ports, snapshot).await
    }

    /// The source aggregator's stored route, admitted by routing again for this
    /// mint-only leg. Only the provider/model and variant are taken from the
    /// stored attempt. The Broca runner comes from routing's current answer: an
    /// aliased provider (a paid API-key pool, for example) reaches Broca only
    /// through the credential pin in `runner.auth`, and the
    /// runner frozen hours ago may name a key routing has since fenced. Uses the
    /// same pin-only admission as the full refire's synthesizer pin, so a route
    /// routing no longer admits can move to another login for the same model or
    /// hold; it never falls back to another model.
    pub(super) async fn admitted_spec_mint_only_route(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        leg: InheritedAggregatorLeg,
        recovered: Option<AdmittedSynthesizerPin>,
    ) -> Result<Option<AdmittedSpecAggregator>, ManagerOpError> {
        if leg.is_parked(ports, &snapshot.consult.consult_id)? {
            return Ok(None);
        }
        if let Some(chair) = recovered {
            return Ok(Some(AdmittedSpecAggregator::from_chair(chair)));
        }
        let (route_key, frozen_params) = self.spec_mint_only_route(ports, snapshot).await?;
        let variant = frozen_params.get("variant").and_then(Value::as_str);
        self.admit_spec_aggregator_leg(ports, snapshot, &route_key, variant, leg)
            .await
    }

    pub async fn prepare_spec_mint_only_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        recovered: Option<AdmittedSynthesizerPin>,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        let attempt_n = if recovered.is_some() {
            1 + snapshot
                .attempts
                .iter()
                .filter(|attempt| attempt.subject_key == SPEC_MINT_ONLY_AGGREGATOR_SUBJECT)
                .map(|attempt| attempt.attempt_n)
                .max()
                .unwrap_or_default()
        } else {
            1
        };
        let Some(mut admitted) = self
            .admitted_spec_mint_only_route(
                ports.as_ref(),
                snapshot,
                InheritedAggregatorLeg::MintOnlyGeneration,
                recovered,
            )
            .await?
        else {
            return Ok(None);
        };
        let round_zero = self.consult_round_zero(ports.as_ref(), &snapshot.consult.consult_id)?;
        self.mark_chair_spend_option(
            ports.as_ref(),
            &snapshot.consult,
            round_zero.as_ref(),
            &mut admitted.prompt_params,
        )
        .await;
        let campaign =
            self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
        let mut prompt = spec_mint_only_aggregator_prompt(&campaign)?;
        let evidence = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(ManagerOpError::store)?
            .iter()
            .map(evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()
            .map_err(ManagerOpError::corrupt)?;
        if !evidence.is_empty() {
            // No panel round runs in mint-only mode. Give the slice planner the
            // retained repository evidence and the refire's frozen includes here.
            prompt.push_str("\n\nRepository evidence for slice planning:\n");
            prompt.push_str(&render_consult_evidence_package(
                &snapshot.consult,
                &evidence,
                Path::new(&snapshot.consult.repository_root()),
            ));
        }
        let fold_bytes = serialized_spec_fold_bytes(&campaign.spec_document_json);
        let (aggregator_material, dynamic_message) =
            crate::spec::campaign::spec_aggregator_role_leg(
                ports.store().as_ref(),
                &campaign.campaign_id,
                prompt,
                &ports.require_live_tool_catalog("broca")?,
            )
            .map_err(|wire_err| ManagerOpError {
                code: wire_err.code,
                message: wire_err.message,
            })?;
        let route_context = admitted.route_context(Some(
            json!({
                "spec": true,
                "mintOnly": true,
                (AGGREGATOR_FOLD_BYTES_CONTEXT_KEY): fold_bytes,
            })
            .to_string(),
        ));
        self.prepare_consult_attempt(
            ports.clone(),
            &snapshot.consult,
            ConsultPhase::Merge,
            0,
            SPEC_MINT_ONLY_AGGREGATOR_SUBJECT,
            attempt_n,
            &admitted.route_key,
            admitted.prompt_params,
            dynamic_message.as_str().to_string(),
            Some(aggregator_material.fixed_prefix().to_string()),
            Value::Array(Vec::new()),
            None,
            route_context,
        )
        .map(Some)
    }

    pub async fn spec_runtime_spec_drive_synthesize_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        if let Some(attempt) = slice_plan_reask_attempts(snapshot)
            .into_iter()
            .filter(|attempt| attempt.phase_epoch == snapshot.consult.phase_epoch)
            .max_by_key(|attempt| attempt.attempt_n)
        {
            if self
                .recover_chair_spend(ports.as_ref(), snapshot, attempt, CompletionKind::FinalText)
                .await?
            {
                return Ok(false);
            }
        }
        let Some(result) = snapshot.synthesis_result.as_ref() else {
            return Err(ManagerOpError::corrupt(
                "spec synthesis phase has no final aggregator result",
            ));
        };
        let value: Value = serde_json::from_str(&result.result_json)
            .map_err(|error| ManagerOpError::corrupt(format!("spec final result: {error}")))?;
        let prior_retries = if spec_is_mint_only_refire(&snapshot.consult) {
            // Mint-only promises exactly one generation leg. A missing plan from
            // that leg parks immediately instead of spending a re-ask leg.
            1
        } else {
            slice_plan_reask_failure_count(snapshot)
        };
        let campaign = ports
            .store()
            .get_campaign(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("spec synthesis campaign is missing"))?;
        let document = stored_spec_document(&campaign)?;
        let append_only_files = prefrontal_core::campaign::spec::validated_append_only_files(
            &document.append_only_files,
        )
        .map_err(ManagerOpError::invalid)?;
        match mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
            &value,
            &result.attempt_id,
            prior_retries,
            document.plan_caps(),
            spec_slice_plan_execution(&campaign),
            &append_only_files,
        ) {
            MintSlicePlanOutcome::Present(plan) => {
                self.advance_spec_synthesize_with_classified_plan(ports.clone(), snapshot, plan)
                    .await
            }
            MintSlicePlanOutcome::Rejected { plan, rejection } => {
                self.recover_rejected_slice_plan(
                    ports.clone(),
                    snapshot,
                    &campaign,
                    &plan,
                    &rejection,
                )
                .await
            }
            MintSlicePlanOutcome::Reask(absent) | MintSlicePlanOutcome::Park(absent) => {
                let attempts = slice_plan_reask_attempts(snapshot);
                let credit_refused = attempts
                    .iter()
                    .copied()
                    .max_by_key(|attempt| attempt.attempt_n)
                    // A third refusal can't move to another account, because the store
                    // takes no fourth attempt. An earlier fold's refusal says nothing
                    // about this one.
                    .filter(|attempt| {
                        attempt.attempt_n < MAX_SLICE_PLAN_REASK_ATTEMPT_N
                            && attempt.phase_epoch == snapshot.consult.phase_epoch
                            && crate::consult::runtime::attempt_billing_exhausted(attempt)
                    });
                let prior_retries = if let Some(refused) = credit_refused {
                    if let Some(chair) = self
                        .retry_chair_after_billing(
                            ports.as_ref(),
                            &snapshot.consult,
                            &attempts,
                            refused,
                            CompletionKind::FinalText,
                        )
                        .await?
                    {
                        let prompt = spec_slice_plan_reask_prompt(
                            &document,
                            &absent,
                            campaign.integration_ref.as_deref(),
                        );
                        self.send_spec_slice_plan_reask(
                            ports.clone(),
                            snapshot,
                            &campaign,
                            prompt,
                            Some(chair),
                        )
                        .await?;
                        return Ok(false);
                    }
                    prior_retries.max(1)
                } else {
                    prior_retries
                };
                self.recover_absent_slice_plan(ports.clone(), snapshot, &absent, prior_retries)
                    .await
            }
        }
    }

    pub async fn advance_spec_synthesize_with_classified_plan(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        plan: SpecSlicePlan,
    ) -> Result<bool, ManagerOpError> {
        let validation_only = self.ensure_spec_validation_marker(ports.as_ref(), snapshot, None)?;
        let campaign =
            self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
        let mut plan = plan;
        if !validation_only {
            let document = stored_spec_document(&campaign)?;
            let document_text = document.text();
            let append_only_files =
                prefrontal_core::campaign::spec::include_append_only_file_fences(
                    &mut plan,
                    &document.append_only_files,
                )
                .map_err(ManagerOpError::invalid)?;
            if !append_only_files.is_empty() {
                let existing_crates = existing_crate_directories(
                    &prefrontal_base::worktree::checkout_top(&snapshot.consult.repository_root()),
                );
                let validation = validate_slice_plan_against_spec_and_crates_with_execution_and_append_only_files(
                    &plan,
                    document.plan_caps(),
                    &document_text,
                    &existing_crates,
                    spec_slice_plan_execution(&campaign),
                    &append_only_files,
                );
                if !validation.valid {
                    let rejection = SlicePlanRejected {
                        classes: validation.rejection_classes(),
                        detail: validation.rejection_finding(),
                    };
                    return self
                        .recover_rejected_slice_plan(
                            ports.clone(),
                            snapshot,
                            &campaign,
                            &plan,
                            &rejection,
                        )
                        .await;
                }
            }
        }
        if self
            .hold_spec_mint_for_owner(ports.clone(), snapshot, &campaign, &plan, None)
            .await?
        {
            return Ok(false);
        }
        if validation_only {
            return self.finish_validation_only_spec(ports.as_ref(), &campaign);
        }
        self.park_spec_mint_with_plan(ports.as_ref(), snapshot, &campaign, &plan)
    }

    /// End a validation-only campaign, with or without a usable plan. Its final
    /// aggregator row is the durable report. The store checks that row and the stored
    /// validation-only flag in the transaction that commits Synthesize → Done.
    fn finish_validation_only_spec(
        &self,
        ports: &dyn CampaignPorts,
        campaign: &CampaignRecord,
    ) -> Result<bool, ManagerOpError> {
        let outcome = ports.store().transition_campaign(
            &campaign.campaign_id,
            campaign.lease_generation,
            CampaignPhase::Synthesize,
            campaign.phase_epoch,
            CampaignPhase::Done,
            -1,
            now_ms(),
        )?;
        Ok(matches!(outcome, MutationOutcome::Applied))
    }

    pub fn park_spec_mint_with_plan(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        campaign: &CampaignRecord,
        plan: &SpecSlicePlan,
    ) -> Result<bool, ManagerOpError> {
        let parked = ports
            .store()
            .park_spec_mint_pending(&ParkSpecMintPendingInput {
                campaign_id: snapshot.consult.consult_id.clone(),
                expected_generation: campaign.lease_generation,
                expected_phase_epoch: snapshot.consult.phase_epoch,
                slice_plan_json: serde_json::to_string(plan)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                now: now_ms(),
            })?;
        Ok(matches!(
            parked,
            MutationOutcome::Applied | MutationOutcome::ExistingIdentical
        ))
    }

    pub async fn recover_absent_slice_plan(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        absent: &SlicePlanAbsent,
        prior_retries: u32,
    ) -> Result<bool, ManagerOpError> {
        let validation_only = self.ensure_spec_validation_marker(ports.as_ref(), snapshot, None)?;
        if validation_only {
            let campaign =
                self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
            return self.finish_validation_only_spec(ports.as_ref(), &campaign);
        }
        if slice_plan_absent_ask_is_pending(ports.store().as_ref(), &snapshot.consult.consult_id)? {
            return Ok(false);
        }
        if slice_plan_reask_in_flight(snapshot) {
            return Ok(false);
        }
        match slice_plan_absent_recovery(prior_retries) {
            SlicePlanAbsentRecovery::Reask => {
                self.reask_spec_slice_plan(ports.clone(), snapshot, absent)
                    .await
            }
            SlicePlanAbsentRecovery::Park => {
                self.park_spec_slice_plan_absent(ports.as_ref(), snapshot, absent)
            }
        }
    }

    pub async fn reask_spec_slice_plan(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        absent: &SlicePlanAbsent,
    ) -> Result<bool, ManagerOpError> {
        let campaign = ports
            .store()
            .get_campaign(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("spec campaign is missing"))?;
        let document = stored_spec_document(&campaign)?;
        let prompt =
            spec_slice_plan_reask_prompt(&document, absent, campaign.integration_ref.as_deref());
        if !self
            .send_spec_slice_plan_reask(ports.clone(), snapshot, &campaign, prompt, None)
            .await?
        {
            return self.park_spec_slice_plan_absent(ports.as_ref(), snapshot, absent);
        }
        Ok(false)
    }

    /// Attempt the single machine slice-plan re-ask. Returns true if the leg is
    /// prepared or parked for its account refusal, and false if there was no
    /// stored route or the campaign has no attempt left. The re-ask uses the
    /// corrected attempt's model, admitted again so the send carries routing's
    /// current runner and login.
    pub async fn send_spec_slice_plan_reask(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        campaign: &CampaignRecord,
        prompt: String,
        recovered: Option<AdmittedSynthesizerPin>,
    ) -> Result<bool, ManagerOpError> {
        let leg = InheritedAggregatorLeg::SlicePlanReask;
        if leg.is_parked(ports.as_ref(), &snapshot.consult.consult_id)? {
            return Ok(true);
        }
        // A provider's wait can put several rows under one attempt number, so count
        // on from the highest number of all rounds.
        let attempt_n = slice_plan_reask_attempts(snapshot)
            .iter()
            .map(|attempt| attempt.attempt_n)
            .max()
            .unwrap_or_default()
            + 1;
        if attempt_n > MAX_SLICE_PLAN_REASK_ATTEMPT_N {
            return Ok(false);
        }
        let mut admitted = if let Some(chair) = recovered {
            AdmittedSpecAggregator::from_chair(chair)
        } else {
            let Some((route_key, variant)) = slice_plan_reask_pin(ports.as_ref(), snapshot)? else {
                return Ok(false);
            };
            let Some(admitted) = self
                .admit_spec_aggregator_leg(
                    ports.as_ref(),
                    snapshot,
                    &route_key,
                    variant.as_deref(),
                    leg,
                )
                .await?
            else {
                return Ok(true);
            };
            admitted
        };
        let round_zero = self.consult_round_zero(ports.as_ref(), &snapshot.consult.consult_id)?;
        self.mark_chair_spend_option(
            ports.as_ref(),
            &snapshot.consult,
            round_zero.as_ref(),
            &mut admitted.prompt_params,
        )
        .await;
        let (aggregator_material, dynamic_message) =
            crate::spec::campaign::spec_aggregator_role_leg(
                ports.store().as_ref(),
                &campaign.campaign_id,
                prompt,
                &ports.require_live_tool_catalog("broca")?,
            )
            .map_err(|wire_err| ManagerOpError {
                code: wire_err.code,
                message: wire_err.message,
            })?;
        let route_context = admitted.route_context(None);
        self.prepare_consult_attempt(
            ports.clone(),
            &snapshot.consult,
            ConsultPhase::Synthesize,
            snapshot.consult.round,
            SPEC_SLICE_PLAN_REASK_SUBJECT,
            attempt_n,
            &admitted.route_key,
            admitted.prompt_params,
            dynamic_message.as_str().to_string(),
            Some(aggregator_material.fixed_prefix().to_string()),
            Value::Array(Vec::new()),
            None,
            route_context,
        )?;
        Ok(true)
    }

    /// A generated plan the validator rejects gets exactly one machine re-ask that
    /// carries the validator's reasons and interactions verbatim; only a second
    /// rejection reaches the owner, and the owner ask shows both. The decision is
    /// read from durable attempt rows, so a restart neither re-asks twice (any
    /// re-ask row, settled or not, spends the one re-ask) nor skips it (no row
    /// means no re-ask was ever prepared). A validation-only campaign starts no work,
    /// so it ends here without a re-ask, like one whose plan is valid or missing.
    pub async fn recover_rejected_slice_plan(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        campaign: &CampaignRecord,
        plan: &SpecSlicePlan,
        rejection: &SlicePlanRejected,
    ) -> Result<bool, ManagerOpError> {
        if self.ensure_spec_validation_marker(ports.as_ref(), snapshot, None)? {
            let campaign =
                self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
            return self.finish_validation_only_spec(ports.as_ref(), &campaign);
        }
        if slice_plan_reask_in_flight(snapshot) {
            return Ok(false);
        }
        let attempts = slice_plan_reask_attempts(snapshot);
        let latest_reask = attempts
            .iter()
            .copied()
            .max_by_key(|attempt| attempt.attempt_n);
        let recovered = match latest_reask {
            Some(attempt) => {
                self.retry_chair_after_billing(
                    ports.as_ref(),
                    &snapshot.consult,
                    &attempts,
                    attempt,
                    CompletionKind::FinalText,
                )
                .await?
            }
            None => None,
        };
        if latest_reask.is_none() || recovered.is_some() {
            let document = stored_spec_document(campaign)?;
            let append_only_files = prefrontal_core::campaign::spec::validated_append_only_files(
                &document.append_only_files,
            )
            .map_err(ManagerOpError::invalid)?;
            let validation = validate_slice_plan_with_execution_and_append_only_files(
                plan,
                document.plan_caps(),
                spec_slice_plan_execution(campaign),
                &append_only_files,
            );
            let prompt = spec_slice_plan_rejected_reask_prompt(
                &document,
                rejection,
                &validation,
                campaign.integration_ref.as_deref(),
            );
            if self
                .send_spec_slice_plan_reask(ports.clone(), snapshot, campaign, prompt, recovered)
                .await?
            {
                return Ok(false);
            }
            let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
            return self.park_spec_slice_plan_rejected_after_reask(
                ports.as_ref(),
                snapshot,
                &folder.path,
                rejection,
                Some("no route could carry the machine re-ask, so it was not sent"),
            );
        }
        let latest_reask = latest_reask.expect("the first re-ask was handled above");
        if let Some(error) = latest_reask
            .error_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(|error| error["code"] == SLICE_PLAN_CAP_REGRESSED)
        {
            let reason = format!(
                "{SLICE_PLAN_CAP_REGRESSED}: {}",
                error["detail"]
                    .as_str()
                    .unwrap_or("acceptance-criteria cap regression")
            );
            return self
                .cancel_spec_and_publish_failure(
                    ports.as_ref(),
                    snapshot,
                    CampaignPhase::Synthesize,
                    &reason,
                )
                .await
                .map(|outcome| outcome == MutationOutcome::Applied);
        }
        let reask_outcome = slice_plan_reask_outcome_line(latest_reask);
        let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
        self.park_spec_slice_plan_rejected_after_reask(
            ports.as_ref(),
            snapshot,
            &folder.path,
            rejection,
            Some(&reask_outcome),
        )
    }

    pub fn park_spec_slice_plan_rejected(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
        rejection: &SlicePlanRejected,
    ) -> Result<bool, ManagerOpError> {
        self.park_spec_slice_plan_rejected_after_reask(
            ports,
            snapshot,
            report_folder,
            rejection,
            None,
        )
    }

    /// Park a rejected plan for the owner. `reask_outcome` names what the one
    /// machine re-ask produced, so the ask shows both rejections.
    pub fn park_spec_slice_plan_rejected_after_reask(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
        rejection: &SlicePlanRejected,
        reask_outcome: Option<&str>,
    ) -> Result<bool, ManagerOpError> {
        let class_tokens = rejection.class_tokens();
        let ask_id = slice_plan_rejection_ask_id(&snapshot.consult.consult_id, &class_tokens);
        if AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            return Ok(false);
        }
        let parent = snapshot
            .consult
            .caller_session
            .clone()
            .ok_or_else(|| ManagerOpError::corrupt("spec caller session is missing"))?;
        let now = now_ms();
        let mut report_path = Self::owner_loop_round_report_path(
            report_folder,
            &snapshot.consult.consult_id,
            snapshot.consult.round.max(0),
        );
        let report_write_error = (|| {
            let campaign = ports
                .store()
                .get_campaign(&snapshot.consult.consult_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError::corrupt("spec campaign is missing"))?;
            let report_round = campaign.spec_rounds_used.saturating_sub(1).max(0);
            report_path = Self::owner_loop_decision_report_path(
                ports,
                report_folder,
                &snapshot.consult,
                &campaign,
                report_round,
            )?;
            let document = serde_json::from_str::<SpecDocument>(&campaign.spec_document_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            let rejection_report = self.render_rejected_slice_plan_report(snapshot, rejection);
            self.write_owner_loop_round_report(
                ports,
                snapshot,
                &report_path,
                report_round,
                None,
                &[],
                &campaign,
                &document,
                &BTreeSet::new(),
                &[],
                None,
                None,
                Some(&rejection_report),
            )
        })()
        .err()
        .map(|error: ManagerOpError| error.message);
        let scope_ruling = rejection.needs_scope_ruling();
        let shared_serialization = rejection.classes.iter().any(|class| {
            *class == SlicePlanRejectionClass::SharedSerializedPathsRequireIntegrationRef
        });
        let citation_refusal = rejection
            .classes
            .contains(&SlicePlanRejectionClass::FenceCitationRefused);
        // The machine re-ask already tried to fit the caps. Regenerating the same
        // plan again tends to repeat the overflow, so ask how to split instead.
        let split_ruling = reask_outcome.is_some()
            && rejection
                .classes
                .iter()
                .all(|class| *class == SlicePlanRejectionClass::MechanicalValidationRejected);
        let recommended_option = if citation_refusal {
            "supply citation ruling and refire"
        } else if scope_ruling {
            "supply fence/scope ruling and refire"
        } else if shared_serialization {
            "add integration_ref and refire"
        } else if split_ruling {
            "supply split ruling and refire"
        } else {
            "refire to regenerate the slice plan"
        };
        let recommended_description = if citation_refusal {
            slice_plan_citation_refusal_remedy(&snapshot.consult.consult_id, &rejection.detail)
        } else if scope_ruling {
            "Write a rulings Markdown file that resolves the named fence/scope conflict, then refire so the plan is generated under that ruling.".to_string()
        } else if shared_serialization {
            shared_serialization_remedy(&snapshot.consult.consult_id)
        } else if split_ruling {
            "The automatic re-ask already ran, and the plan still breaks a size cap. Answer with this option and, on the next line, say how to split each slice named above, for example: \"Split s6-integration into s6a (wiring, criteria 1-8) and s6b (end-to-end checks, criteria 9-19).\" Or put that ruling in a Markdown file and refire with prompt_file.".to_string()
        } else {
            "Refire so the aggregator regenerates the rejected machine plan.".to_string()
        };
        let mut question = render_slice_plan_rejected_park_ask(
            &snapshot.consult.consult_id,
            rejection,
            reask_outcome,
        );
        question.push_str(&format!(
            "\n\nOwner-loop report: {}.",
            report_path.display()
        ));
        if let Some(error) = report_write_error.as_deref() {
            question.push_str(&format!(" The report could not be written: {error}"));
        }
        let report_context = match reask_outcome {
            Some(outcome) => format!(
                "Generated slice plan rejection class: {class_tokens}. {} Machine re-ask outcome: {outcome}. Owner-loop report: {}.",
                rejection.detail,
                report_path.display(),
            ),
            None => format!(
                "Generated slice plan rejection class: {class_tokens}. {} Owner-loop report: {}.",
                rejection.detail,
                report_path.display(),
            ),
        };
        let report_context = match report_write_error.as_deref() {
            Some(error) => format!("{report_context} Report write failure: {error}"),
            None => report_context,
        };
        AskStore::record(
            ports.store().as_ref(),
            &RecordAskInput {
                request_id: Some(ask_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: snapshot.consult.consult_id.clone(),
                task_id: Some(snapshot.consult.consult_id.clone()),
                parent_session_id: Some(parent),
                owner_instance_id: Some("broca".to_string()),
                question,
                context: Some(report_context),
                why_it_matters: Some(
                    "The folded spec remains intact, but mint must not relabel a generated-plan rejection as a missing plan."
                        .to_string(),
                ),
                reversibility: Some(0.8),
                scope: Some("spec slice plan rejection ruling".to_string()),
                material_damage: Some(false),
                refs: Some(vec![format!("campaign:{}", snapshot.consult.consult_id)]),
                default_decision: None,
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.0,
                }),
                options: Some(vec![
                    AskOption {
                        label: recommended_option.to_string(),
                        description: Some(recommended_description),
                        tradeoff: None,
                        recommended: Some(true),
                    },
                    AskOption {
                        label: "keep parked".to_string(),
                        description: Some(
                            "Leave the intact fold parked until the rejection can be ruled or regenerated."
                                .to_string(),
                        ),
                        tradeoff: None,
                        recommended: None,
                    },
                ]),
                answer_kind: Some(AskAnswerKind::Single),
                urgency: Some(AskUrgency::High),
                blocking: Some(true),
                asked_at: Some(now),
            },
        )
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(false)
    }

    pub fn park_spec_slice_plan_absent(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        absent: &SlicePlanAbsent,
    ) -> Result<bool, ManagerOpError> {
        let ask_id = slice_plan_absent_ask_id(&snapshot.consult.consult_id);
        if AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            return Ok(false);
        }
        let parent = snapshot
            .consult
            .caller_session
            .clone()
            .ok_or_else(|| ManagerOpError::corrupt("spec caller session is missing"))?;
        let now = now_ms();
        let question = render_slice_plan_absent_park_ask(&snapshot.consult.consult_id, absent);
        AskStore::record(
            ports.store().as_ref(),
            &RecordAskInput {
                request_id: Some(ask_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: snapshot.consult.consult_id.clone(),
                task_id: Some(snapshot.consult.consult_id.clone()),
                parent_session_id: Some(parent),
                owner_instance_id: Some("broca".to_string()),
                question,
                context: Some(
                    "The folded spec rounds are intact; only the machine slice_plan is missing."
                        .to_string(),
                ),
                why_it_matters: Some(
                    "An owner mint decision must not lose accumulated rounds to a null slice plan."
                        .to_string(),
                ),
                reversibility: Some(0.8),
                scope: Some("spec slice plan recovery".to_string()),
                material_damage: Some(false),
                refs: Some(vec![format!("campaign:{}", snapshot.consult.consult_id)]),
                default_decision: None,
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.0,
                }),
                options: Some(vec![
                    AskOption {
                        label: "refire".to_string(),
                        description: Some(
                            "Start a refire so mint can run against a real slice_plan.".to_string(),
                        ),
                        tradeoff: None,
                        recommended: Some(true),
                    },
                    AskOption {
                        label: "keep parked".to_string(),
                        description: Some(
                            "Leave the fold parked until a chair ruling or refire.".to_string(),
                        ),
                        tradeoff: None,
                        recommended: None,
                    },
                ]),
                answer_kind: Some(AskAnswerKind::Single),
                urgency: Some(AskUrgency::High),
                blocking: Some(true),
                asked_at: Some(now),
            },
        )
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(false)
    }

    pub async fn spec_runtime_spec_drive_mint_pending_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let campaign =
            self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
        let plan = serde_json::from_str::<SpecSlicePlan>(
            campaign
                .slice_plan_json
                .as_deref()
                .ok_or_else(|| ManagerOpError::corrupt("MINT_PENDING has no slice plan"))?,
        )
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        if self
            .hold_spec_mint_for_owner(ports.clone(), snapshot, &campaign, &plan, None)
            .await?
        {
            return Ok(false);
        }
        let outcome = ports.store().transition_campaign(
            &campaign.campaign_id,
            campaign.lease_generation,
            CampaignPhase::MintPending,
            campaign.phase_epoch,
            CampaignPhase::Mint,
            -1,
            now_ms(),
        )?;
        Ok(matches!(outcome, MutationOutcome::Applied))
    }

    pub async fn spec_runtime_spec_drive_mint_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let progress = MintProgress::start();
        let campaign =
            self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
        // An owner mint answer authorizes a graph, not missing blocking review content.
        // Check before any graph writes, including legacy marker-bearing rounds.
        progress.step(MintStep::MissingDetails);
        let missing = self.spec_mint_missing_details(ports.as_ref(), snapshot)?;
        if !missing.blocking.is_empty() {
            return self.park_spec_missing_details(ports.as_ref(), snapshot, &missing.blocking);
        }
        progress.step(MintStep::IntegrationRefCheck);
        // The plan names files from the top of the checkout.
        let repo_root =
            prefrontal_base::worktree::checkout_top(&snapshot.consult.repository_root());
        let integration_commit = match campaign
            .integration_ref
            .as_deref()
            .map(|reference| {
                // Nobody chose the default branch, so a stale one doesn't stop its campaign.
                if is_unnamed_integration_ref(&snapshot.consult.prompt_json, reference) {
                    resolve_campaign_integration_ref(&repo_root, reference)
                } else {
                    validate_campaign_integration_ref(&repo_root, reference)
                }
            })
            .transpose()
        {
            Ok(resolved) => resolved.map(|branch| branch.sha),
            // Ask the owner to repair a stale integration branch instead of
            // retrying and failing the consult.
            Err(error)
                if matches!(
                    error.code,
                    "integration_ref_behind_upstream"
                        | "integration_ref_diverged_from_upstream"
                        | "integration_ref_upstream_not_found"
                ) =>
            {
                let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
                return self.park_spec_stale_integration_ref(
                    ports.as_ref(),
                    snapshot,
                    &folder.path,
                    &campaign,
                    &error,
                );
            }
            Err(error) => return Err(error),
        };
        progress.step(MintStep::PlanParse);
        let plan_json = campaign
            .slice_plan_json
            .as_deref()
            .ok_or_else(|| ManagerOpError::corrupt("MINT has no validated slice plan"))?;
        let parsed: Value = serde_json::from_str(plan_json)
            .map_err(|error| ManagerOpError::corrupt(format!("spec slice plan: {error}")))?;
        let document = stored_spec_document(&campaign)?;
        let append_only_files = prefrontal_core::campaign::spec::validated_append_only_files(
            &document.append_only_files,
        )
        .map_err(ManagerOpError::invalid)?;
        let mut plan = match mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
            &json!({ "slice_plan": parsed }),
            "mint",
            1,
            document.plan_caps(),
            spec_slice_plan_execution(&campaign),
            &append_only_files,
        ) {
            MintSlicePlanOutcome::Present(plan) => plan,
            MintSlicePlanOutcome::Rejected { rejection, .. } => {
                return Err(ManagerOpError::corrupt(format!(
                    "MINT received a rejected slice plan classified {}: {}",
                    rejection.class_tokens(),
                    rejection.detail
                )))
            }
            MintSlicePlanOutcome::Reask(absent) | MintSlicePlanOutcome::Park(absent) => {
                return Err(ManagerOpError {
                    code: SLICE_PLAN_ABSENT,
                    message: absent.detail,
                })
            }
        };
        normalize_mint_fences(&mut plan);
        let document_text = document.text();
        let append_only_files = prefrontal_core::campaign::spec::include_append_only_file_fences(
            &mut plan,
            &append_only_files,
        )
        .map_err(ManagerOpError::invalid)?;
        progress.step(MintStep::OwnerHold);
        if self
            .hold_spec_mint_for_owner(
                ports.clone(),
                snapshot,
                &campaign,
                &plan,
                integration_commit.as_deref(),
            )
            .await?
        {
            return Ok(false);
        }
        progress.step(MintStep::PlanValidation);
        let existing_crates = existing_crate_directories(&repo_root);
        let validation =
            validate_slice_plan_against_spec_and_crates_with_execution_and_append_only_files(
                &plan,
                document.plan_caps(),
                &document_text,
                &existing_crates,
                spec_slice_plan_execution(&campaign),
                &append_only_files,
            );
        if !validation.valid {
            return Err(ManagerOpError::corrupt(format!(
                "MINT received an invalid slice plan: {}",
                validation.rejection_finding()
            )));
        }
        progress.step(MintStep::CitationChecks);
        let (plan, rejection) =
            check_mint_fence_citations(plan, document, repo_root, integration_commit).await?;
        if let Some(rejection) = rejection {
            // A citation refusal is a plan rejection like any other: the fold the
            // owner accepted stays intact and the campaign parks for a ruling and a
            // refire. Cancelling here would leave an owner who had accepted
            // the fold with nothing to refire.
            let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
            return self.park_spec_slice_plan_rejected(
                ports.as_ref(),
                snapshot,
                &folder.path,
                &rejection,
            );
        }
        progress.step(MintStep::PrepareGraph);
        let ordinals = plan
            .slices
            .iter()
            .enumerate()
            .map(|(index, slice)| (slice.id.as_str(), index + 1))
            .collect::<HashMap<_, _>>();
        let plan_dependencies = plan
            .slices
            .iter()
            .map(|slice| {
                slice
                    .dependencies
                    .iter()
                    .map(|dependency| {
                        ordinals.get(dependency.as_str()).copied().ok_or_else(|| {
                            ManagerOpError::corrupt(format!(
                                "slice {} depends on unknown slice {dependency}",
                                slice.id
                            ))
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let plan_order = PlanSliceOrder::from_edges(
            plan_dependencies
                .iter()
                .enumerate()
                .flat_map(|(index, deps)| deps.iter().map(move |&from| (from, index + 1))),
        );
        // Waits mint adds beyond the plan's own dependencies, recorded with the
        // graph so the owner can see them and drop them with work unblock.
        let mut fence_waits = Vec::new();
        let slices = plan
            .slices
            .iter()
            .zip(plan_dependencies)
            .enumerate()
            .map(|(index, (slice, mut dependencies))| {
                // Ordinary overlapping fences still need the settled predecessor's
                // base. Explicit append-only files are excluded so independent row
                // additions do not serialize otherwise parallel slices, and so are
                // lockfiles, whose conflicts are resolved at merge.
                for (earlier_index, earlier) in plan.slices[..index].iter().enumerate() {
                    if plan_order.orders(earlier_index + 1, index + 1) {
                        continue;
                    }
                    let shared_paths = Self::spec_slice_fence_shared_paths(
                        &earlier.file_fence,
                        &slice.file_fence,
                        &append_only_files,
                    );
                    if shared_paths.is_empty() {
                        continue;
                    }
                    dependencies.push(earlier_index + 1);
                    fence_waits.push(prefrontal_core::work_graph::types::MintFenceWait {
                        earlier: earlier_index + 1,
                        later: index + 1,
                        shared_paths,
                    });
                }
                dependencies.sort_unstable();
                dependencies.dedup();
                let mismatches = validation
                    .fence_spec_mismatches
                    .iter()
                    .filter(|mismatch| mismatch.slice_id == slice.id)
                    .cloned()
                    .collect::<Vec<_>>();
                MintSliceInput {
                    title: slice.id.clone(),
                    acceptance_criteria: slice.acceptance_criteria.clone(),
                    dependencies,
                    file_fence: slice.file_fence.clone(),
                    description: mint_fence_spec_description(
                        &slice.file_fence,
                        &mismatches,
                        &append_only_files,
                        &validation
                            .spec_path_warnings
                            .iter()
                            .filter(|warning| warning.slice_id == slice.id)
                            .map(|warning| warning.detail())
                            .collect::<Vec<_>>(),
                    ),
                }
            })
            .collect();
        let rigor_rank = |value: Option<&str>| match value {
            Some("R3" | "r3") => 3,
            Some("R2" | "r2") => 2,
            _ => 1,
        };
        let rigor = match rigor_rank(campaign.spec_rigor_assessed.as_deref())
            .min(rigor_rank(campaign.spec_rigor_user_ceiling.as_deref()))
        {
            3 => RigorLevel::R3,
            2 => RigorLevel::R2,
            _ => RigorLevel::R1,
        };
        let rounds = ports
            .store()
            .list_spec_rounds(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        let blocking_findings = rounds.last().and_then(spec_round_blocking).unwrap_or(0);
        if blocking_findings > 0 || !missing.nonblocking.is_empty() {
            let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
            write_spec_mint_review_output(
                &folder.path,
                &snapshot.consult,
                &campaign,
                &rounds,
                &missing.nonblocking,
            )
            .map_err(ManagerOpError::executor)?;
        }
        // The composed store operation replaces the older `.mint_graph(&MintGraphInput`
        // call followed by a separate phase CAS, so graph and phase records share
        // one durable fence.
        let input = MintGraphInput {
            campaign_id: campaign.campaign_id.clone(),
            revision: campaign.spec_rounds_used,
            rigor,
            epic_title: spec_epic_title(&campaign),
            spec_document_ref: campaign
                .spec_draft_path
                .clone()
                .unwrap_or_else(|| format!("campaign:{}:spec", campaign.campaign_id)),
            slices,
        };
        let slice_texts = input
            .slices
            .iter()
            .flat_map(|slice| {
                std::iter::once(slice.title.clone())
                    .chain(slice.description.clone())
                    .chain(slice.acceptance_criteria.iter().cloned())
            })
            .collect();
        progress.step(MintStep::EvidenceFreeze);
        let evidence_document = crate::spec::slice_evidence::freeze_for_mint(
            ports.store(),
            &self.ctx.projects_consumer,
            &campaign.campaign_id,
            slice_texts,
        )
        .await
        .map_err(|failure| match failure {
            CitationFailure::Unresolved(message) => ManagerOpError {
                code: "spec_evidence_unresolved",
                message,
            },
            CitationFailure::Unchecked(unchecked) => {
                self.hold_for_unchecked_citations(ports.as_ref(), &snapshot.consult, &unchecked);
                ManagerOpError {
                    code: prefrontal_base::routing_wait::CITATIONS_UNCHECKED,
                    message: unchecked.reason,
                }
            }
        })?;
        progress.step(MintStep::DraftAndDemandReads);
        let draft = ports
            .store()
            .get_spec_draft_snapshot(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        let slice_demand = spec_draft_slice_demand(draft.as_ref())?;
        progress.step(MintStep::StoreMint);
        let minted = ports
            .store()
            .mint_spec_graph_with_demand(
                &input,
                CampaignFence {
                    lease_generation: campaign.lease_generation,
                    phase: CampaignPhase::Mint,
                    round: campaign.round_cursor,
                    phase_epoch: campaign.phase_epoch,
                },
                now_ms(),
                &fence_waits,
                Some((&campaign.spec_document_json, &evidence_document)),
                &slice_demand,
            )
            .map_err(|error| ManagerOpError::store(error))?;
        if !minted.replayed {
            progress.step(MintStep::RecordActivity);
            self.ctx.activity.record_for_session(
                prefrontal_base::activity_ledger::Activity::campaign_minted_with_added_waits(
                    &campaign.campaign_id,
                    &input.epic_title,
                    input.slices.len(),
                    &fence_waits,
                ),
                Arc::clone(ports.store()),
                snapshot.consult.caller_session.as_deref(),
            );
        }
        Ok(true)
    }

    /// Final backstop for zero-round generation and replayed synthesis/mint states.
    /// A refire fire record or an ancestor's answer is provenance, not approval of
    /// the newly generated candidate, and an answer about one plan doesn't approve
    /// the plan a re-ask put in its place. Reuse the owner loop, including its continue
    /// and park choices, rather than adding a second answer protocol.
    async fn hold_spec_mint_for_owner(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        campaign: &CampaignRecord,
        plan: &SpecSlicePlan,
        integration_commit: Option<&str>,
    ) -> Result<bool, ManagerOpError> {
        let document = serde_json::from_str::<SpecDocument>(&campaign.spec_document_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        if document.mint != SpecMintPolicy::Owner {
            return Ok(false);
        }
        let decision_round = campaign.spec_rounds_ran().saturating_sub(1).max(0);
        let plan_digest = mint_plan_digest(plan, &document)?;
        let decisions = ports
            .store()
            .list_spec_decisions(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        if decisions
            .iter()
            .rev()
            .find(|decision| {
                decision.kind == SpecDecisionKind::OwnerAnswer
                    && decision.actor == "campaign_owner"
                    && decision.trigger.is_none()
            })
            .is_some_and(|decision| {
                explicit_spec_owner_mint_answer(decision, decision_round, &plan_digest)
            })
        {
            return Ok(false);
        }
        let repo_root =
            prefrontal_base::worktree::checkout_top(&snapshot.consult.repository_root());
        let integration_commit = match integration_commit {
            Some(commit) => Some(commit.to_owned()),
            None => {
                resolve_mint_integration_commit(&repo_root, campaign.integration_ref.as_deref())
                    .await?
            }
        };
        if let Some(rejection) =
            check_owner_candidate_fence_citations(plan, &document, repo_root, integration_commit)
                .await?
        {
            let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
            self.park_spec_slice_plan_rejected(ports.as_ref(), snapshot, &folder.path, &rejection)?;
            self.spec
                .clear_spec_dispatch_reprobes_for_campaign(&campaign.campaign_id);
            return Ok(true);
        }
        let findings = ports
            .store()
            .list_spec_rounds(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?
            .last()
            .map(|round| serde_json::from_str::<Vec<SpecFinding>>(&round.findings_json))
            .transpose()
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?
            .unwrap_or_default();
        let assessment = ConvergenceAssessment {
            trajectory: vec![],
            novelty_rate: 0.0,
            chair_supply: None,
            verdict: Verdict::Escalate,
            continue_rounds: Some(1),
            read: "The candidate is ready for owner inspection before mint.".to_string(),
            unknown_fields: BTreeMap::new(),
        };
        let context = OwnerLoopAssessmentContext {
            refused_revisions: BTreeMap::new(),
            ledger: owner_loop_round_ledger(
                &findings,
                &document.sections.keys().cloned().collect::<Vec<_>>(),
                &[],
                vec![],
            ),
            assessment,
        };
        // The ledger keeps one row for equal decisions. Naming the plan gives a second
        // question in the same round a row of its own, later than the answer to the
        // first, which otherwise still reads as a mint under way.
        let mut recorded = context.assessment.clone();
        recorded
            .unknown_fields
            .insert(OWNER_PLAN_DIGEST_KEY.to_string(), json!(plan_digest));
        self.record_owner_loop_assessment_and_verdict(
            ports.as_ref(),
            &campaign.campaign_id,
            decision_round,
            &recorded,
            now_ms(),
        )?;
        let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
        let ask = self.build_owner_loop_escalation_ask(
            ports.as_ref(),
            snapshot,
            &folder.path,
            decision_round,
            &context,
            &findings,
            campaign,
            &document,
            &BTreeSet::new(),
            &[],
            Some(plan),
            Some(MINT_OWNER_DECISION_TRIGGER),
            None,
            now_ms(),
        )?;
        let next_round = campaign.spec_rounds_ran();
        let mut panels = ports
            .store()
            .list_panel_rounds(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        let mut refired_source = None;
        if panels.is_empty() {
            if let Some(source) = campaign.refired_from.as_deref() {
                panels = ports
                    .store()
                    .list_panel_rounds(source)
                    .map_err(ManagerOpError::store)?;
                if !panels.is_empty() {
                    refired_source = ports
                        .store()
                        .get_consult_snapshot(source)
                        .map_err(ManagerOpError::store)?;
                }
            }
        }
        // Existing seats can be carried into another review round. A fresh
        // selection belongs to Continue, not to approval of the mint candidate:
        // a shortfall can require its own blocking owner answer.
        let mut panel = panels.pop().map(|panel| PanelRoundInput {
            consult_id: campaign.campaign_id.clone(),
            round: next_round,
            panel_json: panel.panel_json,
            runner_up_json: panel.runner_up_json,
            admission_snapshot_ref: panel.admission_snapshot_ref,
            shortfall_json: panel.shortfall_json,
            selection_meta_json: panel.selection_meta_json,
        });
        if let Some(panel) = panel.as_mut() {
            // Replacements are stored with the attempts of the campaign that made
            // them, and this campaign's next round no longer reads the source's.
            let seated_by = refired_source.as_ref().unwrap_or(snapshot);
            crate::consult::panel_record::keep_in_round(panel, &seated_by.attempts)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        }
        let parked = ports
            .store()
            .park_spec_owner_mint(
                campaign,
                panel.as_ref(),
                plan,
                &ask,
                decision_round,
                now_ms(),
            )
            .map_err(ManagerOpError::store)?;
        if parked {
            // The parked campaign launches nothing until its owner answers; the
            // answer re-arms its re-probes.
            self.spec
                .clear_spec_dispatch_reprobes_for_campaign(&campaign.campaign_id);
        }
        Ok(true)
    }

    pub fn spec_mint_missing_details(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<SpecMissingFindingDetails, ManagerOpError> {
        let mut missing = SpecMissingFindingDetails::default();
        let mut current = snapshot.clone();
        let mut seen = BTreeSet::new();
        loop {
            if !seen.insert(current.consult.consult_id.clone()) {
                return Err(ManagerOpError::corrupt("cycle in mint-only review lineage"));
            }
            let rounds = ports
                .store()
                .list_spec_rounds(&current.consult.consult_id)
                .map_err(ManagerOpError::store)?;
            if let Some(round) = rounds.last() {
                let findings: Vec<SpecFinding> = serde_json::from_str(&round.findings_json)
                    .map_err(|error| {
                        ManagerOpError::corrupt(format!("mint review findings: {error}"))
                    })?;
                for (index, mut finding) in findings.into_iter().enumerate() {
                    if !finding.detail_is_missing() {
                        continue;
                    }
                    let producer = current
                        .member_verdicts
                        .iter()
                        .filter(|verdict| verdict.round == round.round)
                        .find_map(|verdict| {
                            let member: SpecMemberReply =
                                serde_json::from_str(&verdict.verdict_json).ok()?;
                            member
                                .findings
                                .contains(&finding)
                                .then(|| verdict.member_key.clone())
                        })
                        .unwrap_or_else(|| {
                            let model = current
                                .attempts
                                .iter()
                                .rev()
                                .find(|attempt| {
                                    attempt.round == round.round
                                        && crate::spec::is_spec_aggregator_merge(
                                            current.consult.kind,
                                            attempt.phase,
                                            &attempt.subject_key,
                                        )
                                })
                                .and_then(frozen_attempt_route_key)
                                .unwrap_or_else(|| "unknown model".to_string());
                            format!("spec-aggregator/{model}")
                        });
                    finding.stamp_missing_detail(&producer);
                    missing.record(
                        &finding,
                        format!(
                            "{} round {} {}: {}",
                            current.consult.consult_id,
                            round.round,
                            owner_loop_finding_id(index),
                            render_spec_raw_finding(&finding)
                        ),
                    );
                }
            }
            // Mint-only runs no new review: its source findings still govern mint.
            if !spec_is_mint_only_refire(&current.consult) {
                break;
            }
            let source = refired_from_from_prompt(&current.consult.prompt_json)
                .ok_or_else(|| ManagerOpError::corrupt("mint-only refire lost its source"))?;
            current = ports
                .store()
                .get_consult_snapshot(&source)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError::corrupt("mint-only source review is missing"))?;
        }
        if let Some(result) = snapshot.synthesis_result.as_ref() {
            let value: Value = serde_json::from_str(&result.result_json).map_err(|error| {
                ManagerOpError::corrupt(format!("mint final findings: {error}"))
            })?;
            if let Some(raw) = value.get("findings") {
                let findings: Vec<SpecFinding> =
                    serde_json::from_value(raw.clone()).map_err(|error| {
                        ManagerOpError::corrupt(format!("mint final findings: {error}"))
                    })?;
                for (index, mut finding) in findings.into_iter().enumerate() {
                    if finding.detail_is_missing() {
                        let model = snapshot
                            .attempts
                            .iter()
                            .find(|attempt| attempt.attempt_id == result.attempt_id)
                            .and_then(frozen_attempt_route_key)
                            .unwrap_or_else(|| "unknown model".to_string());
                        finding.stamp_missing_detail(&format!("spec-aggregator/{model}"));
                        missing.record(
                            &finding,
                            format!(
                                "final reply finding {}: {}",
                                index + 1,
                                render_spec_raw_finding(&finding)
                            ),
                        );
                    }
                }
            }
        }
        Ok(missing)
    }

    pub fn park_spec_missing_details(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        missing: &[String],
    ) -> Result<bool, ManagerOpError> {
        let campaign_id = &snapshot.consult.consult_id;
        let ask_id = spec_missing_detail_ask_id(campaign_id);
        if AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            return Ok(false);
        }
        let parent = snapshot
            .consult
            .caller_session
            .clone()
            .ok_or_else(|| ManagerOpError::corrupt("spec caller session is missing"))?;
        let now = now_ms();
        AskStore::record(ports.store().as_ref(), &RecordAskInput {
            request_id: Some(ask_id),
            recipient_kind: AskRecipientKind::ParentSession,
            asker_session_id: campaign_id.clone(),
            task_id: Some(campaign_id.clone()),
            parent_session_id: Some(parent),
            owner_instance_id: Some("broca".to_string()),
            question: format!("Campaign {campaign_id} cannot mint: blocking findings lack detail. The fold is intact, but these findings are not settled:\n\n{}\n\nSupply the missing review content inline and run work(action=\"spec\", id=\"{campaign_id}\", prompt=\"<missing review content>\"). A rounds refire must review it; mint-only cannot repair missing findings. Otherwise keep parked.", missing.join("\n\n")),
            context: Some("Missing finding detail is not evidence of convergence.".to_string()),
            why_it_matters: Some("Minting would hide incomplete required review evidence.".to_string()),
            reversibility: Some(0.8),
            scope: Some("spec finding detail recovery".to_string()),
            material_damage: Some(false),
            refs: Some(vec![format!("campaign:{campaign_id}")]),
            default_decision: None,
            silence_policy: Some(AskSilencePolicy {
                mode: SilencePolicyMode::Block,
                wait_until: None,
                effective_autonomy: 0.0,
            }),
            options: None,
            answer_kind: Some(AskAnswerKind::Single),
            urgency: Some(AskUrgency::High),
            blocking: Some(true),
            asked_at: Some(now),
        }).map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(false)
    }

    pub fn park_spec_stale_integration_ref(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
        campaign: &CampaignRecord,
        refusal: &ManagerOpError,
    ) -> Result<bool, ManagerOpError> {
        const REPORT_NOTICE: &str = "## Integration branch status at mint";
        let campaign_id = &snapshot.consult.consult_id;
        let ask_id = format!("spec-integration-ref-{campaign_id}");
        if AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            return Ok(false);
        }
        let parent = snapshot
            .consult
            .caller_session
            .clone()
            .ok_or_else(|| ManagerOpError::corrupt("spec caller session is missing"))?;
        let now = now_ms();
        let report_round = campaign.spec_rounds_used.saturating_sub(1).max(0);
        let report_path = spec_report_path_for_read(
            report_folder,
            campaign_id,
            &Self::owner_loop_decision_report_name(
                ports,
                &snapshot.consult,
                campaign,
                report_round,
            )?,
        );
        let report_write_error = (|| {
            if !report_path.exists() {
                let document = stored_spec_document(campaign)?;
                let plan = campaign
                    .slice_plan_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<SpecSlicePlan>(raw).ok());
                self.write_owner_loop_round_report(
                    ports,
                    snapshot,
                    &report_path,
                    report_round,
                    None,
                    &[],
                    campaign,
                    &document,
                    &BTreeSet::new(),
                    &[],
                    plan.as_ref(),
                    None,
                    None,
                )?;
            }
            let integration_ref = campaign
                .integration_ref
                .as_deref()
                .ok_or_else(|| ManagerOpError::corrupt("stale integration refusal has no integration_ref"))?;
            let resolved = resolve_campaign_integration_ref(
                &snapshot.consult.repository_root(),
                integration_ref,
            )?;
            let existing = std::fs::read_to_string(&report_path).map_err(|error| {
                ManagerOpError::executor(format!(
                    "read owner-loop report {}: {error}",
                    report_path.display()
                ))
            })?;
            let base = existing
                .find(REPORT_NOTICE)
                .map(|offset| &existing[..offset])
                .unwrap_or(&existing)
                .trim_end();
            let updated = format!(
                "{base}\n\n{REPORT_NOTICE}\n\nintegration_ref: `{integration_ref}`\n\ncommit SHA: `{}`\n\n{}\n\nMint parked: `{}`: {}\n",
                resolved.sha,
                Self::render_campaign_upstream_status(&resolved.upstream),
                refusal.code,
                refusal.message,
            );
            prefrontal_base::tracked_io::write(
                prefrontal_core::write_ledger::Domain::Artifacts,
                campaign_id,
                &report_path,
                updated,
            )
            .map_err(|error| {
                ManagerOpError::executor(format!(
                    "write owner-loop report {}: {error}",
                    report_path.display()
                ))
            })?;
            Ok::<(), ManagerOpError>(())
        })()
        .err()
        .map(|error| error.message);

        let question = format!(
            "Campaign {campaign_id} is parked before mint because `{}`: {}. Repair the integration branch using the stated remedy, or point integration_ref at a current branch, then refire. The folded spec and slice plan remain intact. Owner-loop report: {}.",
            refusal.code,
            refusal.message,
            report_path.display(),
        );
        let question = match report_write_error.as_deref() {
            Some(error) => {
                format!("{question} The owner-loop report could not be updated: {error}")
            }
            None => question,
        };
        AskStore::record(
            ports.store().as_ref(),
            &RecordAskInput {
                request_id: Some(ask_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: campaign_id.clone(),
                task_id: Some(campaign_id.clone()),
                parent_session_id: Some(parent),
                owner_instance_id: Some("broca".to_string()),
                question,
                context: Some(format!(
                    "Mint was held for `{}`: {} Owner-loop report: {}.",
                    refusal.code,
                    refusal.message,
                    report_path.display(),
                )),
                why_it_matters: Some(
                    "The campaign must not mint slices from an integration branch that is behind or diverged from its configured upstream."
                        .to_string(),
                ),
                reversibility: Some(0.8),
                scope: Some("spec integration branch before mint".to_string()),
                material_damage: Some(false),
                refs: Some(vec![format!("campaign:{campaign_id}")]),
                default_decision: None,
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.0,
                }),
                options: Some(vec![
                    AskOption {
                        label: "repair integration branch and refire".to_string(),
                        description: Some(refusal.message.clone()),
                        tradeoff: None,
                        recommended: Some(true),
                    },
                    AskOption {
                        label: "keep parked".to_string(),
                        description: Some(
                            "Leave the fold and candidate plan unchanged until the integration branch is current."
                                .to_string(),
                        ),
                        tradeoff: None,
                        recommended: None,
                    },
                ]),
                answer_kind: Some(AskAnswerKind::Single),
                urgency: Some(AskUrgency::High),
                blocking: Some(true),
                asked_at: Some(now),
            },
        )
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(false)
    }
}

#[derive(Default)]
pub struct SpecMissingFindingDetails {
    pub(super) blocking: Vec<String>,
    pub nonblocking: Vec<String>,
}

impl SpecMissingFindingDetails {
    fn record(&mut self, finding: &SpecFinding, rendered: String) {
        if finding.missing_detail_prevents_mint() {
            self.blocking.push(rendered);
        } else {
            self.nonblocking.push(rendered);
        }
    }
}

/// Only a fresh reopen advances a drive pass. `AlreadyReopened` is the steady state of
/// every item that once had a rejected attempt; counting it as progress would spin a
/// campaign with one rejected slice to the iteration cap on every pass and delay its launches.
pub fn rejection_recovery_is_progress(recovery: &CampaignDeliveryRejectionOutcome) -> bool {
    matches!(recovery, CampaignDeliveryRejectionOutcome::Reopened { .. })
}

/// Conservatively count how many slices a prose slice_plan section describes.
///
/// Two enumeration styles are recognized: explicit slice-id markers such as
/// `S1`/`S2` (as headings or list items) and top-level numbered list items
/// (`1. ...`, `2. ...`). Explicit slice-id markers win when present because
/// they are the most reliable signal; numbered items are a fallback for prose
/// that does not use slice ids. Returns None when the section carries no
/// recognizable slice enumeration (callers treat that as "cannot cross-check").
pub fn inventory_prose_slice_count(prose: &str) -> Option<usize> {
    let mut slice_ids: BTreeSet<u32> = BTreeSet::new();
    let mut numbered_items = 0usize;
    for line in prose.lines() {
        if let Some(id) = prose_slice_id_marker(line) {
            slice_ids.insert(id);
        } else if is_top_level_numbered_item(line) {
            numbered_items += 1;
        }
    }
    if !slice_ids.is_empty() {
        Some(slice_ids.len())
    } else if numbered_items > 0 {
        Some(numbered_items)
    } else {
        None
    }
}

/// Read a leading `S<digits>` slice-id marker from a prose line, ignoring
/// markdown heading hashes, list bullets, and bold markers. Recognizes lines
/// like "### S1", "- S2:", "**S3** ...", and "- **S4** ...". Returns the slice
/// number, or None when the line does not start with a slice-id marker.
pub fn prose_slice_id_marker(line: &str) -> Option<u32> {
    let mut text = line.trim_start();
    // Peel leading markdown decoration one marker at a time so combined forms
    // like "- **S4** ..." reduce to the slice id. Bold "**" is peeled before a
    // single "*" bullet so a bold marker is not mistaken for a bullet.
    loop {
        let before = text;
        text = text.trim_start_matches('#').trim_start();
        if let Some(rest) = text.strip_prefix("**").or_else(|| text.strip_prefix("__")) {
            text = rest.trim_start();
            continue;
        }
        if let Some(rest) = text.strip_prefix('-').or_else(|| text.strip_prefix('+')) {
            text = rest.trim_start();
            continue;
        }
        if text.starts_with('*') && !text.starts_with("**") {
            text = text[1..].trim_start();
            continue;
        }
        if text == before {
            break;
        }
    }
    let rest = text.strip_prefix('S')?;
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    // Require a word boundary after the number so "S12x" is not read as slice 12.
    if rest[digits.len()..].starts_with(|c: char| c.is_alphanumeric() || c == '_') {
        return None;
    }
    digits.parse::<u32>().ok()
}

/// True for a top-level numbered list item like "1. foo" or "2) bar". Indented
/// lines are treated as nested sub-lists and ignored so they do not inflate the
/// slice count; a bare "1." or a version string like "1.2.3" is not an item.
pub fn is_top_level_numbered_item(line: &str) -> bool {
    let bytes = line.as_bytes();
    if bytes.first().is_some_and(u8::is_ascii_whitespace) {
        return false;
    }
    let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
    if digits == 0 {
        return false;
    }
    let mut chars = line[digits..].chars();
    if !matches!(chars.next(), Some('.') | Some(')')) {
        return false;
    }
    let after = chars.as_str();
    after.starts_with(char::is_whitespace) && !after.trim_start().is_empty()
}

/// Detail prefixes of the findings the module itself adds to a round after the
/// aggregator replies: a slice plan the mechanical checks reject, a final spec
/// missing required sections, and a prose slice inventory the machine plan does
/// not cover. No panel member or aggregator wrote these, so the owner-loop ask
/// counts them apart (`is_mechanical_spec_finding`). Every producer builds its
/// detail from these constants so the count cannot drift from the wording.
pub const SPEC_MECHANICAL_SLICE_PLAN_REJECTION_PREFIX: &str = "mechanical slice-plan rejection: ";
pub const SPEC_MECHANICAL_MISSING_SECTIONS_PREFIX: &str =
    "final spec is missing required sections; the panel blocks on them: ";
pub const SPEC_MECHANICAL_PROSE_DIVERGENCE_PREFIX: &str = "slice_plan prose describes ";

/// Whether the module, not a panel member or the aggregator, filed this finding.
pub fn is_mechanical_spec_finding(finding: &SpecFinding) -> bool {
    finding.id.is_none()
        && [
            SPEC_MECHANICAL_SLICE_PLAN_REJECTION_PREFIX,
            SPEC_MECHANICAL_MISSING_SECTIONS_PREFIX,
            SPEC_MECHANICAL_PROSE_DIVERGENCE_PREFIX,
        ]
        .iter()
        .any(|prefix| finding.detail.starts_with(prefix))
}

/// Cross-check the machine slice plan against the prose slice_plan section.
/// Returns a blocking coherence finding when the prose clearly describes MORE
/// slices than the structured plan carries, so the rounds engine surfaces the
/// divergence instead of the mint silently under-covering the prose. No finding
/// when the prose inventory is unparseable or does not exceed the machine count.
pub fn prose_slice_plan_divergence_finding(
    prose: Option<&str>,
    machine_slice_count: usize,
) -> Option<SpecFinding> {
    let inventory = inventory_prose_slice_count(prose?)?;
    if inventory > machine_slice_count {
        Some(SpecFinding {
            id: None,
            category: SpecFindingCategory::Coherence,
            detail: format!(
                "{SPEC_MECHANICAL_PROSE_DIVERGENCE_PREFIX}{inventory} slices but the machine plan carries {machine_slice_count}; the structured plan under-covers the prose slice plan"
            ),
            blocking: true,
            section: Some("slice_plan".to_string()),
            evidence_need: None,
        })
    } else {
        None
    }
}

pub use prefrontal_base::worktree::new_project::SOURCE_FILE_EXTENSIONS as SPEC_CITATION_SOURCE_EXTENSIONS;

/// Named refusal for ambiguous wildcard citations. A directory prefix only
/// counts as citation evidence when a slice explicitly fences that directory.
pub const CITATION_IS_DIRECTORY: &str = "citation_is_directory";
/// Leads a mint refusal for a slice fence that overlaps a front-matter
/// `read_only` path.
pub const READ_ONLY_FENCE_REFUSED: &str = "read_only_fence_refused";

pub const AMBIGUOUS_WILDCARD_CITATION_RULE: &str = "ambiguous wildcard citations must name concrete files or a slice directory fence as dir/ (dir/** is normalized to dir/); command arguments inside Markdown code spans or fenced command blocks are not file citations, while configuration-value lines are excluded unless they also describe slice fences";

#[derive(Clone, Copy)]
pub struct MarkdownCodeFence {
    start: usize,
    marker: u8,
    length: usize,
}

pub fn markdown_fence_marker(line: &str) -> Option<MarkdownCodeFence> {
    let bytes = line.as_bytes();
    let indent = bytes.iter().take_while(|byte| **byte == b' ').count();
    if indent > 3 {
        return None;
    }
    let marker = *bytes.get(indent)?;
    if !matches!(marker, b'`' | b'~') {
        return None;
    }
    let length = bytes[indent..]
        .iter()
        .take_while(|byte| **byte == marker)
        .count();
    (length >= 3).then_some(MarkdownCodeFence {
        start: indent,
        marker,
        length,
    })
}

pub fn closes_markdown_fence(line: &str, fence: MarkdownCodeFence) -> bool {
    markdown_fence_marker(line).is_some_and(|closing| {
        closing.marker == fence.marker
            && closing.length >= fence.length
            && line.as_bytes()[closing.start + closing.length..]
                .iter()
                .all(u8::is_ascii_whitespace)
    })
}

pub fn inline_markdown_code_ranges(line: &str) -> Vec<std::ops::Range<usize>> {
    let bytes = line.as_bytes();
    let mut ranges = Vec::new();
    let mut cursor = 0;
    while cursor < bytes.len() {
        let Some(open_start) = bytes[cursor..].iter().position(|byte| *byte == b'`') else {
            break;
        };
        let open_start = cursor + open_start;
        if open_start > 0 && bytes[open_start - 1] == b'\\' {
            cursor = open_start + 1;
            continue;
        }
        let open_end = open_start
            + bytes[open_start..]
                .iter()
                .take_while(|byte| **byte == b'`')
                .count();
        let delimiter_length = open_end - open_start;
        let mut search = open_end;
        let mut close = None;
        while search < bytes.len() {
            let Some(relative) = bytes[search..].iter().position(|byte| *byte == b'`') else {
                break;
            };
            let candidate = search + relative;
            let candidate_end = candidate
                + bytes[candidate..]
                    .iter()
                    .take_while(|byte| **byte == b'`')
                    .count();
            if candidate_end - candidate == delimiter_length {
                close = Some((candidate, candidate_end));
                break;
            }
            search = candidate_end;
        }
        if let Some((close_start, close_end)) = close {
            ranges.push(open_end..close_start);
            cursor = close_end;
        } else {
            cursor = open_end;
        }
    }
    ranges
}

pub fn shell_word_ranges(code: &str) -> Vec<std::ops::Range<usize>> {
    let mut words = Vec::new();
    let mut start = None;
    for (offset, character) in code.char_indices() {
        if character.is_whitespace() {
            if let Some(word_start) = start.take() {
                words.push(word_start..offset);
            }
        } else if start.is_none() {
            start = Some(offset);
        }
    }
    if let Some(word_start) = start {
        words.push(word_start..code.len());
    }
    words
}

pub fn is_command_name(word: &str) -> bool {
    let word = word.trim_matches(|character: char| {
        matches!(character, '\'' | '"' | '$' | '>' | ',' | ':' | '.')
    });
    if word.is_empty()
        || word
            .chars()
            .any(|character| matches!(character, '*' | '?' | '[' | ']'))
    {
        return false;
    }
    if word.starts_with("./")
        || word.starts_with("../")
        || word.starts_with('/')
        || word.starts_with("~/")
        || word.starts_with("node_modules/.bin/")
    {
        return true;
    }
    if word.contains('/')
        || !word.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '_' | '-' | '.')
        })
    {
        return false;
    }
    !matches!(
        word.to_ascii_lowercase().as_str(),
        "a" | "an"
            | "the"
            | "this"
            | "that"
            | "these"
            | "those"
            | "is"
            | "are"
            | "was"
            | "were"
            | "be"
            | "been"
            | "being"
            | "and"
            | "or"
            | "not"
            | "of"
            | "in"
            | "on"
            | "by"
            | "from"
            | "with"
            | "as"
            | "it"
            | "we"
            | "you"
            | "they"
            | "file"
            | "files"
            | "path"
            | "paths"
            | "glob"
            | "wildcard"
            | "value"
            | "values"
            | "configuration"
            | "config"
    )
}

pub fn is_shell_environment_assignment(word: &str) -> bool {
    let Some((name, _)) = word.split_once('=') else {
        return false;
    };
    let mut characters = name.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

pub fn command_arguments_in_segment(code: &str, line_offset: usize) -> Vec<std::ops::Range<usize>> {
    let words = shell_word_ranges(code);
    let command_index = words.iter().position(|word| {
        let value = &code[word.clone()];
        !value
            .trim_matches(|character| matches!(character, '$' | '>'))
            .is_empty()
            && !is_shell_environment_assignment(value)
    });
    let Some(command_index) = command_index else {
        return Vec::new();
    };
    if !is_command_name(&code[words[command_index].clone()]) {
        return Vec::new();
    }
    words
        .into_iter()
        .skip(command_index + 1)
        .map(|word| line_offset + word.start..line_offset + word.end)
        .collect()
}

pub fn command_argument_ranges(
    line: &str,
    code_range: std::ops::Range<usize>,
) -> Vec<std::ops::Range<usize>> {
    let code = &line[code_range.clone()];
    let mut ranges = Vec::new();
    let mut segment_start = 0;
    let mut offset = 0;
    while offset < code.len() {
        if matches!(code.as_bytes()[offset], b';' | b'|' | b'&') {
            ranges.extend(command_arguments_in_segment(
                &code[segment_start..offset],
                code_range.start + segment_start,
            ));
            offset += 1;
            while offset < code.len() && matches!(code.as_bytes()[offset], b'|' | b'&') {
                offset += 1;
            }
            segment_start = offset;
        } else {
            offset += 1;
        }
    }
    ranges.extend(command_arguments_in_segment(
        &code[segment_start..],
        code_range.start + segment_start,
    ));
    ranges
}

pub fn command_argument_ranges_in_line(
    line: &str,
    fenced_code: bool,
) -> Vec<std::ops::Range<usize>> {
    let code_ranges = if fenced_code {
        vec![0..line.len()]
    } else {
        inline_markdown_code_ranges(line)
    };
    code_ranges
        .into_iter()
        .flat_map(|range| command_argument_ranges(line, range))
        .collect()
}

/// Extract the repository paths a folded spec cites.
///
/// Concrete paths are evidence; ambiguous wildcard references are reported together.
/// Command arguments inside code are not file citations; configuration examples
/// are also distinct when the line identifies their configuration context.
#[cfg(any(test, feature = "test-support"))]
pub fn folded_spec_path_citations(spec_text: &str) -> Result<BTreeSet<String>, String> {
    folded_spec_path_citations_with_directory_fences(spec_text, &BTreeSet::new())
}

pub fn folded_spec_path_citations_with_directory_fences(
    spec_text: &str,
    directory_fences: &BTreeSet<String>,
) -> Result<BTreeSet<String>, String> {
    let scan = scan_spec_path_citations(spec_text, directory_fences, None);
    if scan.wildcards.is_empty() {
        Ok(scan.citations)
    } else {
        let refusals = scan
            .wildcards
            .iter()
            .map(|(section, path, line)| {
                format!("section {section:?}: \"{path}\" (text: {line:?})")
            })
            .collect::<Vec<_>>();
        Err(format!(
            "{CITATION_IS_DIRECTORY} refusal: {AMBIGUOUS_WILDCARD_CITATION_RULE}:\n{}",
            refusals.join("\n")
        ))
    }
}

#[derive(Default)]
pub(super) struct SpecPathCitationScan<'a> {
    citations: BTreeSet<String>,
    pub(super) wildcards: Vec<(&'a str, String, &'a str)>,
    pub(super) directory_aliases: Vec<std::ops::Range<usize>>,
}

/// Punctuation that ends a sentence, not a path.
const SENTENCE_PUNCTUATION: [char; 5] = ['.', ',', ';', ':', ')'];

/// Whether the `*` or `?` after a path in prose belongs to the sentence: it closes
/// emphasis (`**src/**: the client`) or asks a question (`in docs/?`). `before` is the
/// line up to the path; stars inside its code spans, `code`, are no emphasis.
fn is_prose_mark(before: &str, code: &[std::ops::Range<usize>], suffix: &str) -> bool {
    let mark = suffix.trim_end_matches(SENTENCE_PUNCTUATION);
    let emphasis = mark.trim_start_matches('?');
    if mark.is_empty() || !emphasis.bytes().all(|byte| byte == b'*') {
        return false;
    }
    if emphasis.is_empty() {
        return true;
    }
    let bytes = before.as_bytes();
    let mut open = false;
    let mut at = 0;
    while at < bytes.len() {
        let length = bytes[at..].iter().take_while(|byte| **byte == b'*').count();
        if length == 0 {
            at += 1;
            continue;
        }
        let end = at + length;
        if length == emphasis.len() && !code.iter().any(|range| range.contains(&at)) {
            let after_word = at > 0 && !bytes[at - 1].is_ascii_whitespace();
            let before_word = bytes
                .get(end)
                .is_none_or(|next| !next.is_ascii_whitespace());
            // Emphasis opens before a word, at the start of the line, after a space or
            // after a bracket or quote. The stars of `src/**` follow a path instead.
            let opens =
                at == 0 || matches!(bytes[at - 1], b' ' | b'\t' | b'(' | b'[' | b'"' | b'\'');
            if open && after_word {
                open = false;
            } else if !open && opens && before_word {
                open = true;
            }
        }
        at = end;
    }
    open
}

pub(super) fn scan_spec_path_citations<'a>(
    spec_text: &'a str,
    directory_fences: &BTreeSet<String>,
    edit_section: Option<&'a str>,
) -> SpecPathCitationScan<'a> {
    let mut scan = SpecPathCitationScan::default();
    let mut section = edit_section.unwrap_or("(unsectioned)");
    let mut fenced_code = None;
    let mut next_line_start = 0;
    for raw_line in spec_text.split_inclusive('\n') {
        let line = raw_line.lines().next().unwrap_or_default();
        let line_start = next_line_start;
        next_line_start += raw_line.len();
        if fenced_code.is_none() {
            if let Some(heading) = line.strip_prefix("## ") {
                section = edit_section.unwrap_or(heading);
                continue;
            }
        }
        if let Some(fence) = fenced_code {
            if closes_markdown_fence(line, fence) {
                fenced_code = None;
                continue;
            }
        } else if let Some(fence) = markdown_fence_marker(line) {
            fenced_code = Some(fence);
            continue;
        }
        // A standalone pin declares evidence to read, not a path to edit.
        if fenced_code.is_none()
            && prefrontal_base::task_lifecycle::brief_validation::pinned_references::is_standalone_pinned_reference(line)
        {
            continue;
        }
        // Configuration examples are not claims about files a slice will change.
        // Explicit fence language takes precedence even on configuration lines.
        let lower_line = line.to_ascii_lowercase();
        let config_value = [
            "tsconfig",
            "biome",
            "config value",
            "config literal",
            "configuration value",
            "configuration literal",
        ]
        .iter()
        .any(|label| lower_line.contains(label))
            && !["file_fence", "file fence", "slice fences", "slice fence"]
                .iter()
                .any(|label| lower_line.contains(label));
        let command_arguments = command_argument_ranges_in_line(line, fenced_code.is_some());
        let code = inline_markdown_code_ranges(line);
        let patterns = code
            .iter()
            .filter(|range| {
                let path = line[(*range).clone()].trim();
                !path.chars().any(char::is_whitespace)
                    && crate::spec::slice_evidence::is_path_placeholder(path)
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut token = String::new();
        let mut token_start = None;
        let mut finish = |token: &mut String, token_start: Option<usize>, glob_suffix: &str| {
            let is_command_argument = token_start.is_some_and(|start| {
                command_arguments
                    .iter()
                    .any(|argument| argument.contains(&start))
            });
            if is_command_argument
                || token_start
                    .is_some_and(|start| patterns.iter().any(|range| range.contains(&start)))
            {
                token.clear();
                return;
            }
            let candidate = token
                .trim_start_matches("./")
                .trim_end_matches(SENTENCE_PUNCTUATION);
            let glob_suffix = glob_suffix.trim_end_matches(SENTENCE_PUNCTUATION);
            let lower = candidate.to_ascii_lowercase();
            // A bare slash is NOT path evidence: prose is full of fractions
            // ("presence/absence", "189/R42"), and a slash-only rule would refuse
            // a converged spec on its own English. A
            // citation must anchor on a known repo root segment or carry a
            // source extension; slashless bare filenames with extensions stay
            // admitted (README.md style).
            const SPEC_CITATION_ROOT_SEGMENTS: &[&str] = &[
                "crates/",
                "src/",
                "scripts/",
                "script/",
                "tests/",
                "test/",
                "packages/",
                "docs/",
                "sql/",
                ".cortexkit/",
                ".github/",
                "assets/",
            ];
            let has_extension = SPEC_CITATION_SOURCE_EXTENSIONS
                .iter()
                .any(|extension| lower.ends_with(extension));
            let is_path_shaped = SPEC_CITATION_ROOT_SEGMENTS
                .iter()
                .any(|root| candidate.starts_with(root))
                || has_extension;
            let edit_glob = edit_section.is_some()
                && !glob_suffix.is_empty()
                && (candidate.contains('/')
                    || glob_suffix.trim_start_matches(['*', '?']).starts_with('/'));
            if (is_path_shaped || edit_glob || directory_fences.contains(candidate))
                && !candidate.contains("://")
            {
                // Refire edits apply before the successor has a slice plan. Keep
                // the alias's byte range so application can change only the `**`.
                if edit_section.is_some()
                    && !config_value
                    && glob_suffix == "**"
                    && token.ends_with('/')
                    && directory_fence(candidate).is_some()
                {
                    if let Some(start) = token_start {
                        let at = line_start + start + token.len();
                        scan.directory_aliases.push(at..at + 2);
                    }
                } else if candidate.ends_with('/')
                    && matches!(glob_suffix, "" | "*" | "**")
                    && directory_fences.contains(candidate)
                {
                    // A bare wildcard can name the directory the slice already fences.
                    scan.citations.insert(candidate.to_string());
                } else if !glob_suffix.is_empty()
                    && (candidate.ends_with('/')
                        || !has_extension
                        || (edit_glob && !matches!(glob_suffix, "*" | "**")))
                {
                    if !config_value {
                        scan.wildcards
                            .push((section, format!("{candidate}{glob_suffix}"), line));
                    }
                } else {
                    // Closing Markdown emphasis after a filename still denotes that file.
                    scan.citations.insert(candidate.to_string());
                }
            }
            token.clear();
        };
        let mut characters = line
            .char_indices()
            .chain(std::iter::once((line.len(), ' ')))
            .peekable();
        while let Some((offset, character)) = characters.next() {
            if character.is_ascii_alphanumeric() || matches!(character, '/' | '_' | '-' | '.') {
                if token.is_empty() {
                    token_start = Some(offset);
                }
                token.push(character);
                continue;
            }
            if token.is_empty() {
                let leading_glob = edit_section.is_some()
                    && matches!(character, '*' | '?')
                    && (offset == 0 || !matches!(line.as_bytes()[offset - 1], b'*' | b'?'))
                    && line[offset..]
                        .trim_start_matches(['*', '?'])
                        .starts_with('/');
                if !leading_glob {
                    continue;
                }
                token_start = Some(offset);
            }
            // The token stops at the first glob character, so `crates/**` arrives
            // here as `crates/` plus a glob run. Collect that run so the refusal can
            // name the token the author actually wrote.
            let mut glob_suffix = String::new();
            if matches!(character, '*' | '?') {
                glob_suffix.push(character);
                while characters.peek().is_some_and(|(_, next)| {
                    next.is_ascii_alphanumeric()
                        || matches!(
                            next,
                            '*' | '?' | '/' | '_' | '-' | '.' | '[' | ']' | '{' | '}'
                        )
                }) {
                    glob_suffix.push(characters.next().map(|(_, next)| next).unwrap_or(' '));
                }
            }
            let start = token_start.take();
            let in_prose = fenced_code.is_none()
                && start.is_some_and(|start| !code.iter().any(|range| range.contains(&start)));
            if in_prose && is_prose_mark(&line[..start.unwrap_or(0)], &code, &glob_suffix) {
                glob_suffix.clear();
            }
            finish(&mut token, start, &glob_suffix);
        }
    }
    scan
}

pub fn fence_path_prefix(fence: &str) -> Option<String> {
    let mut components = Vec::new();
    for component in fence.trim().trim_start_matches("./").split('/') {
        if component.is_empty() {
            continue;
        }
        if component
            .chars()
            .any(|character| matches!(character, '*' | '?' | '[' | ']' | '{' | '}'))
        {
            break;
        }
        components.push(component);
    }
    (!components.is_empty()).then(|| components.join("/"))
}

pub fn citation_is_inside_fence(citation: &str, fence: &str) -> bool {
    let Some(prefix) = fence_path_prefix(fence) else {
        return false;
    };
    citation == prefix
        || citation
            .strip_prefix(&prefix)
            .is_some_and(|remainder| remainder.starts_with('/'))
}

/// A folded spec that anchors its claims on files OUTSIDE the campaign repo (an
/// upstream OpenCode path cited as provenance for a host-contract claim) cannot
/// fence those paths, and must not be refused for it: only citations that
/// resolve inside `repo_root` are fence claims. Out-of-repo citations are named
/// in the refusal so a reader can see they were set aside, not missed.
/// Split folded citations into fence claims (in-repo files a slice may change) and
/// provenance (everything else). A path under `.cortexkit/` is provenance even when
/// it exists in the repo: design bases, drafts, rulings and audit files are what a
/// spec reads, never what a slice fences, and a spec whose only in-repo citations
/// were sibling drafts refused mint with zero overlap by construction.
pub fn partition_fence_claim_citations(
    citations: BTreeSet<String>,
    repo_root: &Path,
) -> (BTreeSet<String>, BTreeSet<String>) {
    citations.into_iter().partition(|citation| {
        let normalized = citation.trim_start_matches("./");
        !normalized.starts_with(".cortexkit/") && repo_root.join(citation).exists()
    })
}

pub fn mint_document_fence_citation_overlap_refusal(
    plan: &SpecSlicePlan,
    document: &SpecDocument,
    repo_root: &Path,
) -> Option<String> {
    mint_document_fence_citation_overlap_refusal_at(plan, document, repo_root, None)
}

fn mint_document_fence_citation_overlap_refusal_at(
    plan: &SpecSlicePlan,
    document: &SpecDocument,
    repo_root: &Path,
    integration_commit: Option<&str>,
) -> Option<String> {
    let body = SpecDocument {
        sections: document
            .sections
            .iter()
            .filter(|(section, _)| !is_ruling_section(section))
            .map(|(section, text)| (section.clone(), text.clone()))
            .collect(),
        ..document.clone()
    };
    mint_fence_citation_overlap_refusal_at(
        plan,
        &body.text(),
        repo_root,
        &document.read_only,
        integration_commit,
    )
}

pub(super) async fn resolve_mint_integration_commit(
    repo_root: &str,
    integration_ref: Option<&str>,
) -> Result<Option<String>, ManagerOpError> {
    let Some(reference) = integration_ref else {
        return Ok(None);
    };
    let repo_root = repo_root.to_owned();
    let reference = reference.to_owned();
    tokio::task::spawn_blocking(move || {
        resolve_campaign_integration_ref(&repo_root, &reference).map(|branch| Some(branch.sha))
    })
    .await
    .map_err(|error| ManagerOpError::store(error.to_string()))?
}

pub(super) async fn check_owner_candidate_fence_citations(
    plan: &SpecSlicePlan,
    document: &SpecDocument,
    repo_root: String,
    integration_commit: Option<String>,
) -> Result<Option<SlicePlanRejected>, ManagerOpError> {
    // Check the fence mint will use, but leave the candidate plan as generated.
    let plan = mint_ready_plan(plan, document)?;
    check_mint_fence_citations(plan, document.clone(), repo_root, integration_commit)
        .await
        .map(|(_, rejection)| rejection)
}

/// The plan with the fences its slices get: mint writes them in one form and adds the
/// document's append-only files.
fn mint_ready_plan(
    plan: &SpecSlicePlan,
    document: &SpecDocument,
) -> Result<SpecSlicePlan, ManagerOpError> {
    let mut plan = plan.clone();
    normalize_mint_fences(&mut plan);
    prefrontal_core::campaign::spec::include_append_only_file_fences(
        &mut plan,
        &document.append_only_files,
    )
    .map_err(ManagerOpError::invalid)?;
    Ok(plan)
}

/// Key of the plan digest in an owner's mint answer and in the assessment recorded
/// with a mint question.
pub(super) const OWNER_PLAN_DIGEST_KEY: &str = "slice_plan_digest";

/// Names a plan by the SHA-256 of its canonical JSON, so an owner's approval counts
/// only for the plan the question showed. It digests the plan as mint would write it:
/// the same candidate keeps its digest from the question to the work graph.
pub(super) fn mint_plan_digest(
    plan: &SpecSlicePlan,
    document: &SpecDocument,
) -> Result<String, ManagerOpError> {
    let plan = serde_json::to_value(mint_ready_plan(plan, document)?)
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
    prefrontal_core::rfc8785::canonical_digest(&plan)
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))
}

async fn check_mint_fence_citations(
    plan: SpecSlicePlan,
    document: SpecDocument,
    repo_root: String,
    integration_commit: Option<String>,
) -> Result<(SpecSlicePlan, Option<SlicePlanRejected>), ManagerOpError> {
    tokio::task::spawn_blocking(move || {
        let root = Path::new(&repo_root);
        let integration_commit = integration_commit.as_deref();
        let refusal = integration_commit
            .and_then(|revision| mint_directory_fence_refusal_at(&plan, root, revision))
            .or_else(|| {
                mint_document_fence_citation_overlap_refusal_at(
                    &plan,
                    &document,
                    root,
                    integration_commit,
                )
            });
        let rejection = refusal.map(|detail| SlicePlanRejected {
            classes: vec![SlicePlanRejectionClass::FenceCitationRefused],
            detail,
        });
        (plan, rejection)
    })
    .await
    .map_err(|error| ManagerOpError::store(error.to_string()))
}

fn directory_fence(fence: &str) -> Option<String> {
    let directory = fence
        .strip_suffix("/**")
        .or_else(|| fence.strip_suffix('/'))?;
    (!directory.is_empty()
        && !directory
            .chars()
            .any(|c| matches!(c, '*' | '?' | '[' | ']' | '{' | '}')))
    .then(|| format!("{directory}/"))
}

pub fn normalized_directory_fence(fence: &str) -> Option<String> {
    directory_fence(&prefrontal_core::campaign::spec::normalize_fence(fence))
}

pub fn normalize_mint_fences(plan: &mut SpecSlicePlan) {
    for slice in &mut plan.slices {
        for fence in &mut slice.file_fence {
            let normalized = prefrontal_core::campaign::spec::normalize_fence(fence);
            *fence = directory_fence(&normalized).unwrap_or(normalized);
        }
    }
}

/// The front-matter `read_only` paths that do not exist where slices are cut
/// from. With an integration commit, a path exists when `git ls-tree` lists it
/// there, and a `dir/` path must be a tree; without one, the campaign root's
/// working tree is checked.
pub fn spec_read_only_paths_missing(
    root: &Path,
    revision: Option<&str>,
    read_only: &[String],
) -> Vec<String> {
    read_only
        .iter()
        .filter(|path| {
            let directory = path.ends_with('/');
            let relative = path.trim_end_matches('/');
            let Some(revision) = revision else {
                let full = root.join(relative);
                return !(if directory {
                    full.is_dir()
                } else {
                    full.exists()
                });
            };
            let output = prefrontal_base::git_policy::command(
                root,
                std::ffi::OsStr::new("git"),
                false,
                &["ls-tree", "--full-tree", revision, "--", relative],
            )
            .and_then(|mut command| command.output().map_err(|error| error.to_string()));
            match output {
                Ok(output) if output.status.success() => {
                    let entries = String::from_utf8_lossy(&output.stdout);
                    entries.is_empty() || (directory && !entries.starts_with("040000 tree "))
                }
                _ => true,
            }
        })
        .cloned()
        .collect()
}

/// A missing tree is a directory the slice promises to create. An existing blob
/// cannot be granted a directory fence, even if the caller's checkout differs.
pub fn mint_directory_fence_refusal_at(
    plan: &SpecSlicePlan,
    root: &Path,
    revision: &str,
) -> Option<String> {
    for fence in plan.slices.iter().flat_map(|slice| &slice.file_fence) {
        let Some(directory) = normalized_directory_fence(fence) else {
            continue;
        };
        let path = directory.trim_end_matches('/');
        let output = mint_git_tree_output(root, &["ls-tree", "--full-tree", revision, "--", path]);
        match output {
            Ok(output) if output.status.success() => {
                let entries = String::from_utf8_lossy(&output.stdout);
                if !entries.is_empty() && !entries.starts_with("040000 tree ") {
                    return Some(format!("{CITATION_IS_DIRECTORY}: directory fence {fence:?} is not a directory at {revision}; use dir/ (or dir/**) only for an existing or slice-created directory"));
                }
            }
            _ => return Some(format!("cannot verify directory fence {fence:?} at integration ref {revision}; use dir/ (or dir/**) for an existing or slice-created directory")),
        }
    }
    None
}

fn mint_git_tree_output(root: &Path, args: &[&str]) -> Result<std::process::Output, String> {
    prefrontal_base::git_policy::command(root, std::ffi::OsStr::new("git"), false, args)?
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .output()
        .map_err(|error| error.to_string())
}

fn mint_tracked_files(
    repo_root: &Path,
    integration_commit: Option<&str>,
) -> Result<Vec<u8>, String> {
    let output = if let Some(commit) = integration_commit {
        mint_git_tree_output(
            repo_root,
            &["ls-tree", "-r", "-z", "--full-tree", "--name-only", commit],
        )?
    } else {
        prefrontal_base::git_policy::command(
            repo_root,
            std::ffi::OsStr::new("git"),
            false,
            &["ls-files", "-z"],
        )?
        .output()
        .map_err(|error| error.to_string())?
    };
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_string());
    }
    Ok(output.stdout)
}

/// Validate structured fences independently of prose, which may describe config globs.
pub fn mint_slice_fence_refusals(plan: &SpecSlicePlan, repo_root: &Path) -> Vec<String> {
    mint_slice_fence_refusals_at(plan, repo_root, None)
}

fn mint_slice_fence_refusals_at(
    plan: &SpecSlicePlan,
    repo_root: &Path,
    integration_commit: Option<&str>,
) -> Vec<String> {
    let root = repo_root
        .canonicalize()
        .unwrap_or_else(|_| repo_root.to_path_buf());
    let mut refusals = Vec::new();
    let mut tracked_files = None;
    let match_options = glob::MatchOptions {
        require_literal_separator: true,
        ..glob::MatchOptions::new()
    };
    for slice in &plan.slices {
        for fence in &slice.file_fence {
            let normalized = prefrontal_core::campaign::spec::normalize_fence(fence);
            let path = Path::new(&normalized);
            let mut ancestor = repo_root.join(path);
            while !ancestor.exists() && ancestor.pop() {}
            let outside = path.is_absolute()
                || path
                    .components()
                    .any(|part| matches!(part, std::path::Component::ParentDir))
                || ancestor
                    .canonicalize()
                    .is_ok_and(|resolved| !resolved.starts_with(&root));
            let new_directory_subtree = normalized.strip_suffix("/**").is_some_and(|directory| {
                !directory.is_empty()
                    && !directory
                        .chars()
                        .any(|c| matches!(c, '*' | '?' | '[' | ']'))
            });
            let reason = if outside {
                Some("path is outside the repository".to_string())
            } else if normalized
                .chars()
                .any(|c| matches!(c, '*' | '?' | '[' | ']'))
                && !new_directory_subtree
            {
                match glob::Pattern::new(&normalized) {
                    // List tracked paths once, only if a glob needs them. A filesystem
                    // walk can follow symlinked directories out of the checkout.
                    Ok(pattern) => match tracked_files.get_or_insert_with(|| mint_tracked_files(repo_root, integration_commit)) {
                        Ok(paths) => {
                            let mut matches = paths
                                .split(|byte| *byte == 0)
                                .filter(|path| !path.is_empty())
                                .filter_map(|path| std::str::from_utf8(path).ok())
                                .filter(|path| pattern.matches_with(path, match_options))
                                .peekable();
                            if matches.peek().is_none() {
                                Some("glob matches no repository files; write a new folder as `new-folder/**`, and a new file by its full path".to_string())
                            } else if matches.any(|path| {
                                repo_root
                                    .join(path)
                                    .canonicalize()
                                    .is_ok_and(|resolved| !resolved.starts_with(&root))
                            }) {
                                Some("glob resolves outside the repository".to_string())
                            } else {
                                None
                            }
                        }
                        Err(error) => Some(format!(
                            "Git could not list the repository's tracked files to check this glob: {error}"
                        )),
                    },
                    Err(error) => Some(format!("invalid glob: {error}")),
                }
            } else {
                None
            };
            if let Some(reason) = reason {
                refusals.push(format!(
                    "slice {:?} file_fence {fence:?}: {reason}",
                    slice.id
                ));
            }
        }
    }
    refusals
}

/// The fence-citation guard without any `read_only` front matter; tests drive
/// the guard through this shorter form.
#[cfg(any(test, feature = "test-support"))]
pub fn mint_fence_citation_overlap_refusal(
    plan: &SpecSlicePlan,
    spec_text: &str,
    repo_root: &Path,
) -> Option<String> {
    mint_fence_citation_overlap_refusal_with_read_only(plan, spec_text, repo_root, &[])
}

/// Whether a fence and a read-only path can name a common file: one's leading
/// literal path equals or contains the other's. A glob fence is judged by the
/// literal directories before its first glob character, so `crates/**` overlaps
/// a read-only `crates/lib/` even though no file has been matched yet.
pub fn fence_overlaps_read_only_path(fence: &str, read_only: &str) -> bool {
    let (Some(fence), Some(read_only)) = (fence_path_prefix(fence), fence_path_prefix(read_only))
    else {
        return false;
    };
    citation_is_inside_fence(&fence, &read_only) || citation_is_inside_fence(&read_only, &fence)
}

/// The fence-citation guard with the spec's `read_only` front matter applied.
/// A read-only path names code the spec cites as context and that no slice may
/// edit: citations under it are set aside like out-of-repo provenance, and a
/// slice fence overlapping it is refused outright so the edit right is never
/// granted.
pub fn mint_fence_citation_overlap_refusal_with_read_only(
    plan: &SpecSlicePlan,
    spec_text: &str,
    repo_root: &Path,
    read_only: &[String],
) -> Option<String> {
    mint_fence_citation_overlap_refusal_at(plan, spec_text, repo_root, read_only, None)
}

fn mint_fence_citation_overlap_refusal_at(
    plan: &SpecSlicePlan,
    spec_text: &str,
    repo_root: &Path,
    read_only: &[String],
    integration_commit: Option<&str>,
) -> Option<String> {
    let read_only_fences = plan
        .slices
        .iter()
        .flat_map(|slice| slice.file_fence.iter().map(move |fence| (slice, fence)))
        .flat_map(|(slice, fence)| {
            read_only
                .iter()
                .filter(|path| fence_overlaps_read_only_path(fence, path))
                .map(move |path| {
                    format!(
                        "slice {:?} file_fence {fence:?} overlaps read_only path {path:?}; a read-only path is context no slice may edit, so drop it from the fence or from read_only",
                        slice.id
                    )
                })
        })
        .collect::<Vec<_>>();
    if !read_only_fences.is_empty() {
        return Some(format!(
            "{READ_ONLY_FENCE_REFUSED}: {}",
            read_only_fences.join("\n")
        ));
    }
    let mut refusals = mint_slice_fence_refusals_at(plan, repo_root, integration_commit);
    let directory_fences = plan
        .slices
        .iter()
        .flat_map(|slice| &slice.file_fence)
        .filter_map(|fence| normalized_directory_fence(fence))
        .collect();
    let all_citations =
        match folded_spec_path_citations_with_directory_fences(spec_text, &directory_fences) {
            Ok(citations) => citations,
            Err(refusal) => {
                refusals.push(refusal);
                BTreeSet::new()
            }
        };
    if !refusals.is_empty() {
        return Some(refusals.join("\n"));
    }
    let (citations, provenance) = partition_fence_claim_citations(all_citations, repo_root);
    let (read_only_context, citations): (BTreeSet<String>, BTreeSet<String>) =
        citations.into_iter().partition(|citation| {
            read_only
                .iter()
                .any(|path| citation_is_inside_fence(citation.trim_start_matches("./"), path))
        });
    if citations.len() < 3 {
        return None;
    }
    let fences = plan
        .slices
        .iter()
        .flat_map(|slice| {
            slice
                .file_fence
                .iter()
                .map(|fence| fence.trim().to_string())
        })
        .filter(|fence| !fence.is_empty())
        .collect::<BTreeSet<_>>();
    if citations.iter().any(|citation| {
        fences
            .iter()
            .any(|fence| citation_is_inside_fence(citation, fence))
    }) {
        return None;
    }
    // A plan whose every fence names a path that does not exist yet is creating a
    // new module. Its citations are read-only evidence by construction (the code
    // it reads to pin facts is exactly the code it must not touch), so no overlap
    // can ever exist and none is owed. A plan that creates a whole directory is of
    // the same kind, although it also edits files that every new module touches,
    // such as the lockfile or the README. The refusal targets the other shape:
    // fences on code that exists while the spec cites only files nobody fences.
    let any_fence_on_existing_code = fences
        .iter()
        .filter_map(|fence| fence_path_prefix(fence))
        .any(|prefix| repo_root.join(prefix).exists());
    let creates_a_directory = fences
        .iter()
        .filter_map(|fence| normalized_directory_fence(fence))
        .any(|directory| !repo_root.join(directory.trim_end_matches('/')).exists());
    if !any_fence_on_existing_code || creates_a_directory {
        return None;
    }
    Some(format!(
        "fence-citation-overlap refusal: in-repo folded spec citations=[{}]; slice fences=[{}]; out-of-repo citations set aside as provenance=[{}]; read-only context set aside=[{}]. If the slices only read the cited files, refire with front matter at the top of the prompt: a line `---`, then `read_only: [dir/, path/file.rs]`, then `---`. A ruling in prose doesn't mark a file as read-only.",
        citations.into_iter().collect::<Vec<_>>().join(", "),
        fences.into_iter().collect::<Vec<_>>().join(", "),
        provenance.into_iter().collect::<Vec<_>>().join(", "),
        read_only_context.into_iter().collect::<Vec<_>>().join(", "),
    ))
}

pub fn mint_fence_spec_description(
    file_fence: &[String],
    mismatches: &[FenceSpecMismatch],
    append_only_files: &[String],
    warnings: &[String],
) -> Option<String> {
    (!mismatches.is_empty() || !warnings.is_empty() || !append_only_files.is_empty()).then(|| {
        let mismatch_lines = mismatches
            .iter()
            .map(|mismatch| {
                let nearest = if mismatch.nearest_spec_paths.is_empty() {
                    "none".to_string()
                } else {
                    mismatch.nearest_spec_paths.join(", ")
                };
                format!(
                    "fence not found in spec: {} (nearest spec paths: {nearest})",
                    mismatch.fence
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        let mut lines = vec![json!({"fileFence": file_fence}).to_string()];
        if !mismatch_lines.is_empty() {
            lines.push(mismatch_lines);
        }
        if !append_only_files.is_empty() {
            lines.push(format!(
                "{}: append rows only; don't reorder or rewrite existing rows",
                append_only_files.join(", ")
            ));
        }
        lines.extend(
            warnings
                .iter()
                .map(|warning| format!("non-blocking warning: {warning}")),
        );
        lines.join("\n")
    })
}

pub fn slice_plan_absent_ask_id(campaign_id: &str) -> String {
    format!(
        "{}{campaign_id}",
        prefrontal_core::campaign::SpecRefireParkAsk::SlicePlanAbsent.prefix()
    )
}

pub fn spec_missing_detail_ask_id(campaign_id: &str) -> String {
    format!(
        "{}{campaign_id}",
        prefrontal_core::campaign::SpecRefireParkAsk::FindingDetail.prefix()
    )
}

pub fn slice_plan_rejection_ask_id(campaign_id: &str, class_tokens: &str) -> String {
    format!(
        "{}{}-{campaign_id}",
        prefrontal_core::campaign::SpecRefireParkAsk::SlicePlanRejected.prefix(),
        class_tokens.replace(',', "-")
    )
}

/// The store numbers the re-asks of all rounds together and takes three.
const MAX_SLICE_PLAN_REASK_ATTEMPT_N: i64 = 3;

pub fn slice_plan_reask_attempts(snapshot: &ConsultSnapshot) -> Vec<&LlmAttemptRecord> {
    snapshot
        .attempts
        .iter()
        .filter(|attempt| attempt.subject_key == SPEC_SLICE_PLAN_REASK_SUBJECT)
        .collect()
}

pub fn spec_slice_plan_over_cap_counts(plan: &SpecSlicePlan) -> Vec<(&str, usize)> {
    let cap = prefrontal_core::campaign::spec::MAX_SLICE_ACCEPTANCE_LINES;
    plan.slices
        .iter()
        .filter_map(|slice| {
            let count = slice.acceptance_line_count();
            (count > cap).then_some((slice.id.as_str(), count))
        })
        .collect()
}

/// Compare excess lines rather than slice count, so splitting is a real repair.
pub fn spec_slice_plan_cap_regression(
    original: &SpecSlicePlan,
    reasked: &SpecSlicePlan,
) -> Option<String> {
    let cap = prefrontal_core::campaign::spec::MAX_SLICE_ACCEPTANCE_LINES;
    let before = spec_slice_plan_over_cap_counts(original);
    let after = spec_slice_plan_over_cap_counts(reasked);
    let excess =
        |counts: &[(&str, usize)]| counts.iter().map(|(_, count)| count - cap).sum::<usize>();
    let before_excess = excess(&before);
    let after_excess = excess(&after);
    if after_excess <= before_excess {
        return None;
    }
    let describe = |counts: &[(&str, usize)]| {
        counts
            .iter()
            .map(|(id, count)| format!("{id}={count}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let total = |counts: &[(&str, usize)]| counts.iter().map(|(_, count)| count).sum::<usize>();
    Some(format!(
        "slice-plan re-ask increased total over-cap acceptance-criteria lines from {before_excess} to {after_excess} (cap {cap} per slice); original [{}] ({} lines in over-cap slices), re-ask [{}] ({} lines in over-cap slices). Mint stopped; split the slices or merge duplicate criteria without dropping requirements.",
        describe(&before), total(&before), describe(&after), total(&after),
    ))
}

/// Re-asks for the current fold that ended, whatever ended them: a runner that refuses
/// the send spends the re-ask like a reply without a plan does. An account that can't
/// pay is left out, because the driver moves that re-ask to another account once. A
/// re-ask of an earlier round is left out too: it was about another fold.
pub fn slice_plan_reask_failure_count(snapshot: &ConsultSnapshot) -> u32 {
    slice_plan_reask_attempts(snapshot)
        .into_iter()
        .filter(|attempt| {
            attempt.phase_epoch == snapshot.consult.phase_epoch
                && !matches!(
                    attempt.state,
                    LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling
                )
                && !crate::consult::runtime::attempt_billing_exhausted(attempt)
        })
        .count() as u32
}

pub fn slice_plan_reask_in_flight(snapshot: &ConsultSnapshot) -> bool {
    slice_plan_reask_attempts(snapshot)
        .into_iter()
        .any(|attempt| {
            matches!(
                attempt.state,
                LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling
            )
        })
}

pub fn slice_plan_absent_ask_is_pending(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
) -> Result<bool, ManagerOpError> {
    Ok(AskStore::get(store, &slice_plan_absent_ask_id(campaign_id))
        .map_err(|error| ManagerOpError::store(error.to_string()))?
        .is_some_and(|ask| ask.answer.is_none() && ask.consumed_at.is_none()))
}

fn slice_plan_reask_pin(
    ports: &dyn CampaignPorts,
    snapshot: &ConsultSnapshot,
) -> Result<Option<(String, Option<String>)>, ManagerOpError> {
    use crate::consult::runtime::{frozen_chair_variant, recovered_chair_pin};

    if let Some(pin) = recovered_chair_pin(snapshot) {
        return Ok(Some((pin.model, pin.variant)));
    }
    let source = snapshot
        .synthesis_result
        .as_ref()
        .and_then(|result| {
            snapshot
                .attempts
                .iter()
                .find(|attempt| attempt.attempt_id == result.attempt_id)
        })
        .and_then(|attempt| consult_route_identity(attempt).map(|(route, _)| (attempt, route)))
        .or_else(|| {
            snapshot.attempts.iter().rev().find_map(|attempt| {
                crate::spec::is_spec_aggregator_merge(
                    snapshot.consult.kind,
                    attempt.phase,
                    &attempt.subject_key,
                )
                .then(|| consult_route_identity(attempt).map(|(route, _)| (attempt, route)))
                .flatten()
            })
        });
    if let Some((attempt, route)) = source {
        return Ok(Some((route, frozen_chair_variant(ports, attempt)?)));
    }
    Ok(
        serde_json::from_str::<Vec<String>>(&snapshot.consult.available_models_json)
            .ok()
            .and_then(|models| models.into_iter().find(|model| !model.trim().is_empty()))
            .map(|route| (route, None)),
    )
}

pub fn spec_slice_plan_reask_prompt(
    document: &SpecDocument,
    absent: &SlicePlanAbsent,
    integration_ref: Option<&str>,
) -> String {
    let fence_units = document.plan_caps().max_fence_units;
    let execution_and_composition = spec_slice_plan_execution_and_composition_prompt(
        integration_ref,
        fence_units,
        &document.read_only,
    );
    let document = serde_json::to_string_pretty(document)
        .unwrap_or_else(|_| serde_json::to_string(document).unwrap_or_else(|_| "{}".to_string()));
    let reply_fields = spec_aggregator_reply_field_list(fence_units);
    format!(
        "SLICE PLAN ABSENT\nFailure code: {SLICE_PLAN_ABSENT}.\n{reply_fields}.\n{execution_and_composition}\nThe fold is intact; only the machine slice_plan is missing.\n{}\nThe owner-loop contract requires a candidate slice_plan with every assessment, including ESCALATE, so an explicit owner fold-and-mint answer can use the existing mint gate without another model round.\nReturn exactly one JSON object using schema \"{SPEC_AGGREGATOR_REPLY_SCHEMA_V1}\" whose slice_plan is the required machine structure {{schema:1,declared_slice_count:N,shared_serialized_paths:[optional shared source paths],slices:[{{id,acceptance_criteria,dependencies,file_fence}}]}}. Do not revise folded sections. Do not invent unsupported repository facts. Absence stays absence: if the spec cannot support a plan, keep slice_plan null rather than fabricating an empty one.\n\nCURRENT FOLDED SPEC DOCUMENT\n{document}",
        absent.detail
    )
}

pub fn render_slice_plan_absent_park_ask(campaign_id: &str, absent: &SlicePlanAbsent) -> String {
    format!(
        "Campaign {campaign_id} cannot mint: {SLICE_PLAN_ABSENT}. {} The folded spec rounds are intact. Refire this campaign so mint can run against a real slice_plan; a null plan must not terminalize the fold.\n\n1. refire\n2. keep parked",
        absent.detail
    )
}

pub fn render_slice_plan_rejected_park_ask(
    campaign_id: &str,
    rejection: &SlicePlanRejected,
    reask_outcome: Option<&str>,
) -> String {
    let classes = rejection.class_tokens();
    let scope_ruling = rejection.needs_scope_ruling();
    let shared_serialization = rejection
        .classes
        .iter()
        .any(|class| *class == SlicePlanRejectionClass::SharedSerializedPathsRequireIntegrationRef);
    let citation_refusal = rejection
        .classes
        .contains(&SlicePlanRejectionClass::FenceCitationRefused);
    let split_ruling = reask_outcome.is_some()
        && rejection
            .classes
            .iter()
            .all(|class| *class == SlicePlanRejectionClass::MechanicalValidationRejected);
    let remedy = if citation_refusal {
        slice_plan_citation_refusal_remedy(campaign_id, &rejection.detail)
    } else if scope_ruling {
        format!(
            "Write a fence/scope ruling for the named paths inline, then run work(action=\"spec\", id=\"{campaign_id}\", prompt=\"---\\nrounds: 0\\n---\\n<fence/scope ruling>\"). The plan is regenerated under that ruling before the unchanged mint gates run."
        )
    } else if shared_serialization {
        shared_serialization_remedy(campaign_id)
    } else if split_ruling {
        format!(
            "The re-ask already missed the cap, so regenerating alone would likely miss it again. Say how to split each slice named above, then run work(action=\"spec\", id=\"{campaign_id}\", prompt=\"---\\nrounds: 0\\n---\\nSplit s6-integration into s6a (wiring, criteria 1-8) and s6b (end-to-end checks, criteria 9-19).\"), with your own slices in place of the example."
        )
    } else {
        format!(
            "Run work(action=\"spec\", id=\"{campaign_id}\", prompt=\"---\\nrounds: 0\\n---\\n\") to regenerate the machine plan before the unchanged mint gates run."
        )
    };
    let option = if citation_refusal {
        "supply citation ruling and refire"
    } else if scope_ruling {
        "supply fence/scope ruling and refire"
    } else if shared_serialization {
        "add integration_ref and refire"
    } else if split_ruling {
        "supply split ruling and refire"
    } else {
        "refire to regenerate the slice plan"
    };
    let reask_line = reask_outcome
        .map(|outcome| {
            format!(
                "\nThe planner was re-asked once with the rejection above, verbatim. Re-asked plan rejection: {outcome}"
            )
        })
        .unwrap_or_default();
    format!(
        "SLICE PLAN REJECTED — {classes}\nCampaign {campaign_id} cannot mint because its generated slice plan was rejected.\nRejection class: {classes}.\nRejection detail: {}{reask_line}\nThe folded spec rounds are intact. {remedy}\n\n1. {option}\n2. keep parked",
        rejection.detail,
    )
}

/// One line naming what the machine slice-plan re-ask produced, read from the
/// error its harvest recorded (code plus detail).
pub fn slice_plan_reask_outcome_line(attempt: &LlmAttemptRecord) -> String {
    let parsed = attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let code = parsed
        .as_ref()
        .and_then(|value| value.get("code"))
        .and_then(Value::as_str);
    let detail = parsed
        .as_ref()
        .and_then(|value| value.get("detail").or_else(|| value.get("message")))
        .and_then(Value::as_str);
    match (code, detail) {
        (Some(code), Some(detail)) => format!("{code}: {detail}"),
        (Some(code), None) => code.to_string(),
        (None, Some(detail)) => detail.to_string(),
        (None, None) => format!(
            "the re-ask attempt {} ended {:?} without a recorded outcome",
            attempt.attempt_id, attempt.state
        ),
    }
}

pub fn spec_slice_plan_rejected_reask_prompt(
    document: &SpecDocument,
    rejection: &SlicePlanRejected,
    validation: &SpecPlanValidation,
    integration_ref: Option<&str>,
) -> String {
    let fence_units = document.plan_caps().max_fence_units;
    let execution_and_composition = spec_slice_plan_execution_and_composition_prompt(
        integration_ref,
        fence_units,
        &document.read_only,
    );
    let document = serde_json::to_string_pretty(document)
        .unwrap_or_else(|_| serde_json::to_string(document).unwrap_or_else(|_| "{}".to_string()));
    let reply_fields = spec_aggregator_reply_field_list(fence_units);
    let reasons = serde_json::to_string_pretty(&validation.rejection_reasons)
        .unwrap_or_else(|_| "[]".to_string());
    let interactions =
        serde_json::to_string_pretty(&validation.interactions).unwrap_or_else(|_| "[]".to_string());
    format!(
        "SLICE PLAN REJECTED\nRejection class: {}.\nRejection detail: {}\n{reply_fields}.\n{execution_and_composition}\nThe fold is intact; only the machine slice_plan was rejected by mechanical validation. This is the one machine re-ask before the owner is asked.\nACCEPTANCE-CRITERIA CAP REPAIR\nFor every slice named over cap in the rejection reasons, split the slice into smaller slices or merge duplicate criteria without dropping requirements. A slice that a chair ruling or draft constraint requires to land whole is the exception: merge its duplicate criteria only, and keep it whole even if it stays over cap, so the owner decides. The cap counts all non-empty physical lines, including newlines inside criterion strings, not array entries. slice_hints bound scope per slice, not the required slice count; splitting a hinted scope is expected. Preserve scope boundaries and dependencies, not the hinted count. Every other resulting slice must meet the cap; an over-cap slice will still be rejected. A re-ask that increases the total excess lines above the per-slice cap stops mint with slice_plan_cap_regressed.\nVALIDATOR REJECTION REASONS (verbatim)\n{reasons}\nCROSS-SLICE INTERACTIONS (verbatim)\n{interactions}\nReturn exactly one JSON object using schema \"{SPEC_AGGREGATOR_REPLY_SCHEMA_V1}\" whose slice_plan is the required machine structure {{schema:1,declared_slice_count:N,shared_serialized_paths:[optional shared source paths],slices:[{{id,acceptance_criteria,dependencies,file_fence}}]}} and resolves every reason above. Do not revise folded sections. Do not invent unsupported repository facts.\n\nCURRENT FOLDED SPEC DOCUMENT\n{document}",
        rejection.class_tokens(),
        rejection.detail,
    )
}

/// The ask id of a campaign parked at MERGE after its aggregator exhausted its
/// retry ladder or tool budget. The store's parked-campaign predicate and refire
/// supersession recognize the same `SpecRefireParkAsk` identity.
pub fn spec_merge_exhausted_park_ask_id(campaign_id: &str) -> String {
    format!(
        "{}{campaign_id}",
        prefrontal_core::campaign::SpecRefireParkAsk::MergeExhausted.prefix()
    )
}

/// The ask id of a mint parked on a fence-citation refusal. A campaign holding
/// this ask at MINT is parked, not in flight, so refire may promote over it.
pub fn mint_citation_park_ask_id(campaign_id: &str) -> String {
    slice_plan_rejection_ask_id(
        campaign_id,
        SlicePlanRejectionClass::FenceCitationRefused.token(),
    )
}

/// What the owner can do about a citation refusal. A directory citation lives in
/// the fold itself, so regenerating only the plan cannot clear it and the remedy
/// is a full refire whose rounds rewrite that citation. A fence-citation overlap
/// is a plan problem, so a mint-only refire under a ruling regenerates the fences.
pub fn slice_plan_citation_refusal_remedy(campaign_id: &str, detail: &str) -> String {
    if detail.starts_with(CITATION_IS_DIRECTORY) {
        format!(
            "The folded spec cites a directory, and regenerating the plan alone cannot change the fold. Write inline rulings naming the concrete repository files that citation stands for, then run work(action=\"spec\", id=\"{campaign_id}\", prompt=\"<citation rulings>\") so the rounds rewrite the citation before mint runs again."
        )
    } else {
        format!(
            "Write inline rulings resolving every listed citation or fence refusal (identify configuration values explicitly, name concrete file citations, and correct unmatched or out-of-repository fences), then run work(action=\"spec\", id=\"{campaign_id}\", prompt=\"---\\nrounds: 0\\n---\\n<citation and fence rulings>\"). The plan is regenerated under that ruling before the unchanged mint gates run."
        )
    }
}

/// The remedy for a plan that declared shared serialized paths on a campaign
/// with no integration ref.
///
/// It names both ways to set the field, because the recipient of this refusal
/// may be holding a live lineage rather than a fresh draft: the previous text
/// said "add an integration_ref to the campaign draft ... then refire", which
/// nobody could execute (a refire assembles its own front matter), and the cost
/// was three refires and a cancelled fresh fire for one seat.
pub fn shared_serialization_remedy(campaign_id: &str) -> String {
    format!(
        "Give the campaign an integration branch that serializes those slices, then mint. On this lineage run work(action=\"spec\", id=\"{campaign_id}\", prompt=\"---\\nrounds: 0\\nintegration_ref: <branch>\\n---\\n\"), which records the ref on the campaign the refire mints. On a fresh fire, declare `integration_ref: <branch>` in the draft front matter instead. The branch must already resolve in the firing directory; mint then cuts each shared-path slice from its tip after the previous slice lands."
    )
}

/// Mint-only legs reuse only the source aggregator's model variant. Routing and
/// the runner own the new attempt's model limits.
pub fn spec_mint_only_variant_from_source(source_payload: Option<&Value>) -> Value {
    source_payload
        .and_then(|payload| payload.get("model"))
        .and_then(|model| model.get("variant"))
        .and_then(Value::as_str)
        .map(|variant| json!({"variant": variant}))
        .unwrap_or_else(|| json!({}))
}

pub fn spec_mint_only_aggregator_prompt(
    campaign: &CampaignRecord,
) -> Result<String, ManagerOpError> {
    let document = stored_spec_document(campaign)?;
    let fence_units = document.plan_caps().max_fence_units;
    let reply_fields = spec_aggregator_reply_field_list(fence_units);
    let execution_and_composition = spec_slice_plan_execution_and_composition_prompt(
        campaign.integration_ref.as_deref(),
        fence_units,
        &document.read_only,
    );
    let prompt = format!(
        "MINT-ONLY SPEC AGGREGATOR LEG\nSPEC AGGREGATOR REPLY SCHEMA {SPEC_AGGREGATOR_REPLY_SCHEMA_V1}\nThis is the only generation leg in a mint-only refire. Regenerate the machine slice plan from the assembled folded specification below. File citations name concrete files. Configuration wildcards must be described on the same line as a tsconfig or biome setting, or labelled a config value or config literal; quoting alone is ambiguous. A file_fence glob must match files that exist already, except new-folder/** for a folder that the slice creates (not new-folder/*); name a new file by its full path, and no fence may name a path outside the repository. Chair rulings in the document are normative and override conflicting earlier text.\n{reply_fields}\n{execution_and_composition}\nFor this leg use findings: [], revised_sections: [], unrevised_sections: {{}}, and a populated slice_plan. Do not revise folded sections, call emit_section, or emit prose outside the JSON object. Every dependencies entry names an earlier slice in this generated plan. Every file_fence is a non-empty array of paths that obeys the fence and slice-size rules above.\n\nASSEMBLED FOLDED SPECIFICATION AND RULINGS\n{}",
        serde_json::to_string_pretty(&document)
            .map_err(|error| ManagerOpError::corrupt(format!("spec document: {error}")))?
    );
    Ok(caller_context_prompt(
        campaign.panel_context.as_deref(),
        prompt,
    ))
}
