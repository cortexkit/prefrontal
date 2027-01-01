//! Consult attempts.

use super::*;
#[path = "carry_block.rs"]
pub(super) mod carry_block;
pub(crate) mod catalog_hold;
mod module_hooks;
mod pictures;
mod prepared_send;
mod runner_outage;
mod scoping;
mod send_block;
use prepared_send::prepared_consult_body;
use runner_outage::store_attempt_outage_refusal;

impl CampaignService {
    pub async fn prepare_classify_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult: &prefrontal_core::consult::ConsultRecord,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        let available_models: Vec<String> = serde_json::from_str(&consult.available_models_json)
            .map_err(|error| {
                ManagerOpError::corrupt(format!("consult available models: {error}"))
            })?;
        let exclude_route_keys: Vec<String> =
            serde_json::from_str(&consult.exclude_route_keys_json).map_err(|error| {
                ManagerOpError::corrupt(format!("consult excluded route keys: {error}"))
            })?;
        let subscription_keys: Vec<String> = serde_json::from_str(&consult.subscription_keys_json)
            .map_err(|error| {
                ManagerOpError::corrupt(format!("consult subscription keys: {error}"))
            })?;
        let selection = match self
            .ctx
            .route_cooldown_recorder
            .select_route(RouteSelectInput {
                cost: None,
                project_root: Some(consult.caller_directory.clone()),
                tier_consumer: None,
                service_tier: None,
                target_agent: "explore".to_string(),
                consumer: Some(prefrontal_core::module_name!(".athena.classifier").to_string()),
                executor: Some(WorkerSubstrate::Broca),
                workload: Some("athena".to_string()),
                completion: Some(CompletionKind::FinalText),
                pin: None,
                pin_origin: None,
                pin_fallback: None,
                requirements: json!({ "iq": 30, "eq": 0 }),
                available_models,
                substrate: Some(WorkerSubstrate::Broca),
                exclude_route_keys,
                required_capabilities: None,
                subscription_keys,
                prefer_prompt_cache: false,
                task_id: Some(consult.consult_id.clone()),
                task_ref: Some(consult_attempt_id(
                    &consult.consult_id,
                    ConsultPhase::Classify,
                    -1,
                    "",
                    1,
                )),
                parent_session_id: consult.caller_session.clone(),
                send_id: None,
                concurrency_slots: None,
            })
            .await
        {
            Ok(selection) => selection,
            Err(error) => {
                return Err(first_phase_selection_error(
                    ports.as_ref(),
                    &consult.consult_id,
                    ConsultPhase::Classify,
                    error,
                )
                .await)
            }
        };
        let selected = selection.selected;
        let registry_context_json = route_metadata_json(
            None,
            &selected.route_key,
            (!selected.capacity_key.is_empty()).then_some(selected.capacity_key.as_str()),
            Some(selection.decision_id.as_str()),
            selection.decision_surface,
            selected.prompt_params["project_id"].as_str(),
        );
        let prompt = classify_consult_prompt(&consult.prompt_json);
        self.prepare_consult_attempt(
            ports.clone(),
            consult,
            ConsultPhase::Classify,
            -1,
            "",
            1,
            &selected.route_key,
            selected.prompt_params,
            prompt,
            Some(CLASSIFY_CONSULT_SYSTEM_PROMPT_V3.to_string()),
            Value::Array(Vec::new()),
            None,
            registry_context_json,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_consult_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult: &prefrontal_core::consult::ConsultRecord,
        phase: ConsultPhase,
        round: i64,
        subject_key: &str,
        attempt_n: i64,
        route_key: &str,
        prompt_params: Value,
        prompt: String,
        system: Option<String>,
        tools: Value,
        temperature: Option<f64>,
        registry_context_json: Option<String>,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        let input = self.consult_attempt_input(
            ports.as_ref(),
            consult,
            phase,
            round,
            subject_key,
            attempt_n,
            route_key,
            &prompt_params,
            prompt,
            system,
            None,
            tools,
            temperature,
            registry_context_json,
        )?;
        let outcome = ports
            .store()
            .prepare_llm_attempt(&input, input.next_action_at)
            .map_err(ManagerOpError::store)?;
        let attempt = match outcome {
            WriteOnceOutcome::Inserted(row)
            | WriteOnceOutcome::ExistingIdentical(row)
            | WriteOnceOutcome::ExistingMismatch(row) => row,
        };
        // A fresh attempt is immediately due (next_action_at = now), but the drive
        // pass that prepared it exits on the phase driver's Ok(false) without ever
        // re-checking due attempts, so the send used to wait for the next recovery
        // tick - a full sweep interval of prepare latency on every attempt. Kick the
        // consult so one more drive pass dispatches the send immediately; the kick
        // deduplicates against any worker already driving this consult. Guarded by
        // the runtime handle because sync unit tests prepare attempts off-runtime.
        if tokio::runtime::Handle::try_current().is_ok() {
            self.kick_consult(ports.as_ref(), consult.consult_id.clone());
        }
        Ok(attempt)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_consult_role_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult: &prefrontal_core::consult::ConsultRecord,
        phase: ConsultPhase,
        round: i64,
        subject_key: &str,
        attempt_n: i64,
        route_key: &str,
        prompt_params: Value,
        prompt: String,
        role_material: prefrontal_base::persona::role::RoleMaterial,
        tools: Value,
        temperature: Option<f64>,
        registry_context_json: Option<String>,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        let input = self.consult_attempt_input(
            ports.as_ref(),
            consult,
            phase,
            round,
            subject_key,
            attempt_n,
            route_key,
            &prompt_params,
            prompt,
            None,
            Some(role_material),
            tools,
            temperature,
            registry_context_json,
        )?;
        // Same single clock read as prepare_consult_attempt.
        let outcome = ports
            .store()
            .prepare_llm_attempt(&input, input.next_action_at)
            .map_err(ManagerOpError::store)?;
        let attempt = match outcome {
            WriteOnceOutcome::Inserted(row)
            | WriteOnceOutcome::ExistingIdentical(row)
            | WriteOnceOutcome::ExistingMismatch(row) => row,
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            self.kick_consult(ports.as_ref(), consult.consult_id.clone());
        }
        Ok(attempt)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn consult_attempt_input(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        phase: ConsultPhase,
        round: i64,
        subject_key: &str,
        attempt_n: i64,
        route_key: &str,
        prompt_params: &Value,
        prompt: String,
        system: Option<String>,
        role_material: Option<prefrontal_base::persona::role::RoleMaterial>,
        tools: Value,
        _temperature: Option<f64>,
        registry_context_json: Option<String>,
    ) -> Result<PrepareLlmAttemptInput, ManagerOpError> {
        self.consult_attempt_input_with_watermark(
            ports,
            consult,
            phase,
            round,
            subject_key,
            attempt_n,
            route_key,
            prompt_params,
            prompt,
            system,
            role_material,
            tools,
            registry_context_json,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn consult_attempt_input_with_watermark(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        phase: ConsultPhase,
        round: i64,
        subject_key: &str,
        attempt_n: i64,
        route_key: &str,
        prompt_params: &Value,
        prompt: String,
        system: Option<String>,
        role_material: Option<prefrontal_base::persona::role::RoleMaterial>,
        tools: Value,
        registry_context_json: Option<String>,
        seated_watermark: Option<i64>,
    ) -> Result<PrepareLlmAttemptInput, ManagerOpError> {
        let short_call = match phase {
            ConsultPhase::Classify => Some(prefrontal_base::short_model_calls::ATHENA_CLASSIFY),
            _ => None,
        };
        let mut effective_prompt_params = prompt_params.clone();
        if let Some(policy) = short_call {
            effective_prompt_params["variant"] = json!(policy.variant);
        }
        let prompt_params = &effective_prompt_params;
        let on_spend_limit = (prompt_params[super::spend_recovery::REFUSE_SPEND] == true)
            .then_some(prefrontal_base::llm_runner_consumer::spend_limit::OnSpendLimit::Refuse);
        let restricted = prompt_params[super::spend_recovery::RESTRICTED_SEAT] == true;
        let registry_context_json = if restricted || on_spend_limit.is_some() {
            let mut context: Value = registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_else(|| json!({}));
            if restricted {
                context[super::spend_recovery::RESTRICTED_SEAT] = json!(true);
            }
            if let Some(expires_at) = prompt_params.get("expires_at_ms") {
                context["spendDecisionExpiresAtMs"] = expires_at.clone();
            }
            Some(context.to_string())
        } else {
            registry_context_json
        };
        let attempt_id = consult_attempt_id(
            consult.consult_id.as_str(),
            phase,
            round,
            subject_key,
            attempt_n,
        );
        let session_id = format!("consult-{}", attempt_id.replace(':', "-"));
        let send_id = format!("send-{attempt_id}");
        let (provider, model) = split_route_key(route_key)?;
        let generation = consult_generation_config(prompt_params);
        let spec_regather =
            crate::spec::is_spec_evidence_regather(consult.kind, phase, subject_key);
        let spec_aggregator_merge =
            crate::spec::is_spec_aggregator_merge(consult.kind, phase, subject_key);
        let spec_merge_reads =
            spec_aggregator_merge && crate::spec::spec_merge_declares_repository_reads(&tools);
        // Thread the roster variant into the model object. Effort used to ride the
        // -pro/-fast model-id monikers (broca translated them), but the host retired
        // -pro in favor of a "max" variant, so a dropped variant now silently runs
        // pinned members at default effort.
        let mut model_json = json!({ "providerID": provider, "modelID": model });
        if let Some(tier) = prompt_params.get("service_tier_chosen") {
            model_json["service_tier_chosen"] = tier.clone();
        }
        if let Some(runner) = prompt_params.get("runner") {
            model_json["runner"] = runner.clone();
        }
        if let Some(variant) = prompt_params.get("variant").and_then(Value::as_str) {
            model_json["variant"] = json!(variant);
        }
        let native_provider = prompt_params["runner"]["provider"]
            .as_str()
            .unwrap_or(&provider);
        let cache = if spec_merge_reads {
            Some(spec_merge_tool_loop_cache_value(
                route_key,
                Some(native_provider),
            ))
        } else {
            consult_cache_value_for_attempt(
                consult.kind,
                phase,
                subject_key,
                route_key,
                Some(native_provider),
            )
        };
        let mut send_payload_json = if let Some(material) = role_material {
            let mut parameters =
                prefrontal_base::provider::role_send::RoleSendParameters::new(provider, model)
                    .with_generation(generation)
                    .with_tool_declarations(tools);
            if let Some(variant) = prompt_params.get("variant").and_then(Value::as_str) {
                parameters = parameters.with_variant(variant);
            }
            if let Some(runner) = prompt_params.get("runner") {
                parameters = parameters.with_runner(runner.clone());
            }
            if let Some(cache) = cache {
                parameters = parameters.with_cache(cache);
            }
            parameters = parameters.with_on_spend_limit(on_spend_limit);
            prefrontal_base::provider::role_send::build_role_send_payload(
                &session_id,
                &send_id,
                &material,
                prefrontal_base::provider::role_send::DynamicMessage::new(prompt),
                parameters,
            )
            .map_err(|error| ManagerOpError::executor(error.to_string()))?
        } else {
            let mut payload = json!({
                "prompt": prompt,
                "system": system,
                "model": model_json,
                "generation": generation,
            });
            if let Some(cache) = cache {
                payload["cache"] = cache;
            }
            prefrontal_base::llm_runner_consumer::build_send_payload_with_spend_limit(
                &session_id,
                &send_id,
                payload,
                tools,
                on_spend_limit,
            )
            .map_err(|error| ManagerOpError::executor(error.to_string()))?
        };
        if let Some(policy) = short_call {
            let mut payload: Value = serde_json::from_str(&send_payload_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            payload[prefrontal_base::short_model_calls::FROZEN_LANE_KEY] = json!(policy.lane);
            send_payload_json = serde_json::to_string(&payload)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        }
        let mut payload: Value = serde_json::from_str(&send_payload_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        if let Some(context) = registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(|context| {
                prefrontal_base::routing_cooldown::DecisionSurface::of_record(context)
                    == prefrontal_base::routing_cooldown::DecisionSurface::V1
            })
        {
            if let Some(decision) = context["decisionId"].as_str() {
                let (provider, model) = split_route_key(route_key)?;
                prefrontal_base::llm_runner_consumer::attach_routing_send(
                    &mut payload,
                    decision,
                    &provider,
                    &model,
                );
            }
        }
        if let Some(tier) = prompt_params
            .get("service_tier_chosen")
            .and_then(Value::as_str)
            .filter(|tier| matches!(*tier, "fast" | "ultrafast"))
        {
            payload["service_tier"] = json!(tier);
        }
        payload["title"] = json!(consult_send_title(
            consult.kind,
            &consult.prompt_json,
            phase,
            subject_key,
        ));
        payload["session_class"] = json!(Self::session_class_for_consult(consult.kind).as_str());
        prefrontal_base::llm_runner_consumer::sanitize_session_send_title_payload(&mut payload);
        // Keep each panel member on one provider account across rounds and retries.
        // Broca accepts a key of at most 256 printable ASCII bytes, and a gather
        // subject is the free-text search request itself (seen up to ~500 chars,
        // non-ASCII included), so the subject goes into the key as a digest.
        payload["conversation_key"] = json!(consult_conversation_key(
            &consult.consult_id,
            &subject_key,
            phase.token(),
        ));
        let single_invocation = matches!(
            phase,
            ConsultPhase::Classify | ConsultPhase::Plan | ConsultPhase::Synthesize
        ) || (consult.kind == ConsultKind::Spec
            && subject_key == SPEC_MINT_ONLY_AGGREGATOR_SUBJECT);
        if single_invocation {
            payload["cache"] = json!({"mode": "none"});
        } else if !spec_regather
            && matches!(
                phase,
                ConsultPhase::Fanout | ConsultPhase::Discuss | ConsultPhase::Merge
            )
        {
            // Routing may change the provider and model in the request. Set a one-hour
            // TTL only when the resulting provider is first-party Anthropic.
            let mut cache = payload.get("cache").cloned().unwrap_or_else(|| json!({}));
            cache
                .as_object_mut()
                .expect("cache parameters are an object")
                .retain(|key, _| key == "key");
            if is_first_party_anthropic(payload["model"]["provider"].as_str()) {
                cache["ttl"] = json!("1h");
            }
            if cache.as_object().is_some_and(|cache| !cache.is_empty()) {
                payload["cache"] = cache;
            } else {
                payload.as_object_mut().unwrap().remove("cache");
            }
        }
        prefrontal_base::llm_runner_consumer::apply_keep_warm_for_purpose(
            &mut payload,
            consult_send_purpose(consult.kind, phase, subject_key),
        );
        // The reply's JSON Schema rides on the frozen send, with the contract's digest so
        // the row records which schema the provider saw. The send path drops the member
        // again unless Broca's role.describe lists the structured_output group, so an older
        // Broca receives exactly the send this attempt would make without a contract.
        if let Some(contract) =
            crate::consult::reply_contracts::for_attempt(consult.kind, phase, subject_key)
        {
            prefrontal_base::structured_output::attach_to_send(&contract, &mut payload)
                .map_err(ManagerOpError::invalid)?;
        }
        send_payload_json = serde_json::to_string(&payload)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let payload_digest = payload_digest(&send_payload_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let now = now_ms();
        let input_evidence_watermark = if let Some(watermark) = seated_watermark {
            watermark
        } else if phase == ConsultPhase::Fanout {
            ports
                .store()
                .list_panel_rounds(&consult.consult_id)
                .map_err(ManagerOpError::store)?
                .into_iter()
                .find(|panel| panel.round == round)
                .map(|panel| panel.evidence_watermark)
                .unwrap_or(0)
        } else {
            0
        };
        let registry_context_json = repository_session::mark_new(
            consult.kind,
            phase,
            subject_key,
            &payload,
            registry_context_json,
        )?;
        let registry_context_json = if let Some(placement) =
            prefrontal_core::manager::substrate::WorkerPlacement::from_model(&model_json)
        {
            let mut context = registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .unwrap_or_else(|| json!({}));
            context["workerPlacement"] = json!(placement);
            Some(context.to_string())
        } else {
            registry_context_json
        };
        Ok(PrepareLlmAttemptInput {
            attempt_id,
            consult_id: consult.consult_id.clone(),
            phase,
            round,
            subject_key: subject_key.to_string(),
            attempt_n,
            input_evidence_watermark,
            send_payload_json,
            payload_digest,
            registry_context_json,
            session_id,
            send_id,
            next_action_at: now,
        })
    }

    pub fn create_consult_successor(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        predecessor: &LlmAttemptRecord,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        self.create_consult_successor_on_route(ports, consult, predecessor, None)
    }

    /// One lower-effort retry per seat/model, only at a variant the catalog offers.
    /// Output limits are unchanged: panel answers can legitimately be long.
    pub async fn output_exhaustion_recovery(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
    ) -> Value {
        let context = attempt
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or(Value::Null);
        // Phase snapshots omit payload bytes; recovery must inspect the frozen
        // send rather than mistake a lean row for a model with no effort variant.
        let frozen = ports
            .store()
            .get_llm_attempt_payload(&attempt.attempt_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| attempt.send_payload_json.clone());
        let payload: Value = serde_json::from_str(&frozen).unwrap_or(Value::Null);
        let variant = payload["model"]["variant"].as_str();
        if context["outputExhaustionRecovery"]["action"] == "reasoning_step_down" {
            return json!({"action": "reseat", "from_variant": variant, "reason": "step_down_already_used"});
        }
        let route = (
            payload["model"]["provider"]
                .as_str()
                .or_else(|| payload["model"]["providerID"].as_str()),
            payload["model"]["model"]
                .as_str()
                .or_else(|| payload["model"]["modelID"].as_str()),
        );
        let (Some(provider), Some(model), Some(variant)) = (route.0, route.1, variant) else {
            return json!({"action": "reseat", "from_variant": variant, "reason": "no_named_variant_to_step_down_from"});
        };
        // The catalog's published efforts are the only reasoning control a send has:
        // Broca admits `model.variant` only from them, and the generation block carries
        // no other effort or thinking-budget field. With no lower one the seat moves to
        // another model.
        match self
            .ctx
            .route_cooldown_recorder
            .model_reasoning_variants(provider, model)
            .await
        {
            Ok(offered) => match next_lower_reasoning_variant(variant, &offered) {
                Some(lower) => {
                    json!({"action": "reasoning_step_down", "from_variant": variant, "to_variant": lower})
                }
                None => {
                    json!({"action": "reseat", "from_variant": variant, "reason": "no_lower_catalog_variant", "offered_variants": offered})
                }
            },
            Err(error) => {
                json!({"action": "reseat", "from_variant": variant, "reason": "catalog_variants_unreadable", "detail": error})
            }
        }
    }

    /// Read a specific send's run, never a reused session's latest run. Scripts
    /// resolve the same selector as the wire endpoint so attribution tests exercise it.
    pub async fn consult_attempt_run_status(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        script: Option<&ConsultProbeScript>,
        session_id: &str,
        run_id: Option<&str>,
    ) -> Result<LlmRunnerStatusSnapshot, prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError>
    {
        if let Some(script) = script {
            // Like the live status reader, use the requested run when the
            // response omits its ID, without replacing an explicit ID.
            let with_run_selector = |mut status: LlmRunnerStatusSnapshot| {
                if status.run_id.is_none() {
                    status.run_id = run_id.map(str::to_owned);
                }
                status
            };
            #[cfg(any(test, feature = "test-support"))]
            if prefrontal_base::test_mode::active() {
                self.consult_run_status_probes
                    .lock()
                    .unwrap()
                    .push(run_id.map(str::to_owned));
            }
            #[cfg(any(test, feature = "test-support"))]
            if prefrontal_base::test_mode::active() {
                if let Some(status) = run_id
                    .or(script.read.lineage_state.last_run_id.as_deref())
                    .and_then(|id| {
                        self.consult_run_statuses_script
                            .lock()
                            .unwrap()
                            .get(id)
                            .cloned()
                    })
                {
                    return Ok(with_run_selector(status));
                }
            }
            return Ok(with_run_selector(script.status.clone()));
        }
        let consumer = consumer.ok_or_else(|| {
            prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::Message(
                "no runner consumer".into(),
            )
        })?;
        let scope = repository_session::stored_selector(ports.store(), session_id)?;
        tokio::time::timeout(
            Duration::from_secs(10),
            prefrontal_base::bus::broca_run_events::read_as(
                prefrontal_base::bus::broca_run_events::read_caller().unwrap_or("consult_poll"),
                consumer.status_snapshot_in(root, session_id, run_id, scope.as_ref()),
            ),
        )
        .await
        .map_err(|_| {
            prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::Message(
                "run.status timed out".into(),
            )
        })?
    }

    pub async fn follow_consult_attempt(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
    ) -> Result<prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse, LlmRunnerConsumerError>
    {
        self.follow_consult_attempt_with_body(ports, root, consumer, attempt, None)
            .await
    }

    async fn follow_consult_attempt_with_body(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        frozen: Option<&LlmAttemptRecord>,
    ) -> Result<prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse, LlmRunnerConsumerError>
    {
        let current = ports
            .store()
            .get_llm_attempt_lean(&attempt.attempt_id)
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
        if current.as_ref().is_some_and(consult_send_is_final_unknown) {
            return Ok(prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Unknown);
        }
        if self.consult_is_paused(ports, &attempt.consult_id) {
            let scope = repository_session::stored_selector(ports.store(), &attempt.session_id)?;
            let scope = scope
                .as_ref()
                .map(prefrontal_base::llm_runner_consumer::RecordedScope::capture);
            let send = current
                .as_ref()
                .and_then(consult_active_turn_marker)
                .and_then(|(_, marker)| marker["sendId"].as_str().map(str::to_owned))
                .unwrap_or_else(|| attempt.send_id.clone());
            return match prefrontal_base::bus::broca_run_events::read_as(
                "consult_send",
                consumer.read_send_status_once(root, &attempt.session_id, scope.as_ref(), &send),
            )
            .await?
            {
                Some(prefrontal_base::llm_runner_consumer::LlmRunnerSendFollow::Reply(reply)) => {
                    Ok(reply.response)
                }
                _ => Ok(prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Unknown),
            };
        }
        if let Some(current) = current
            .as_ref()
            .filter(|current| catalog_hold::follows_by_status_only(current))
        {
            return self
                .follow_seat_by_status(ports, root, consumer, current)
                .await;
        }
        if let Some(current) = current
            .as_ref()
            .filter(|current| consult_continuation_marker(current).is_some())
        {
            return self
                .follow_attempt_reply_repair(ports, root, consumer, current)
                .await;
        }
        if let Some(saved) = current
            .as_ref()
            .and_then(prepared_send::saved_runner_receipt)
            .filter(|reply| reply.runner_wait().is_some())
        {
            // The runner already stored this send. A missing status reply may be
            // part of its restart, so don't treat it as permission to resend.
            let scope = repository_session::stored_selector(ports.store(), &attempt.session_id)?;
            let scope = scope
                .as_ref()
                .map(prefrontal_base::llm_runner_consumer::RecordedScope::capture);
            let response = match prefrontal_base::bus::broca_run_events::read_as(
                "consult_send",
                consumer.follow_runner_owned_send(
                    root,
                    &attempt.session_id,
                    &attempt.send_id,
                    scope.as_ref(),
                ),
            )
            .await
            {
                Ok(response) => response,
                Err(error) if error.is_final_send_unknown() => return Err(error),
                Err(_) => return Ok(saved),
            };
            if self.names_catalog_refusal(&response) {
                return Ok(response);
            }
            self.record_consult_send_receipt(ports, root, consumer, attempt, &response)
                .await?;
            return Ok(response);
        }
        if let Some(refusal) = ports
            .store()
            .attempt_broca_refusal(&attempt.session_id, &attempt.send_id)
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        {
            return Ok(
                prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered {
                    reason: refusal["code"]
                        .as_str()
                        .unwrap_or("send_refused")
                        .to_owned(),
                },
            );
        }
        if current.as_ref().is_some_and(consult_send_outcome_unknown) {
            // Uncertain delivery permits a status read for this exact send, not a replay.
            let scope = repository_session::stored_selector(ports.store(), &attempt.session_id)?;
            let scope = scope
                .as_ref()
                .map(prefrontal_base::llm_runner_consumer::RecordedScope::capture);
            return match consumer
                .read_send_status_once(root, &attempt.session_id, scope.as_ref(), &attempt.send_id)
                .await?
            {
                Some(prefrontal_base::llm_runner_consumer::LlmRunnerSendFollow::Reply(reply)) => {
                    Ok(reply.response)
                }
                _ => Ok(prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Unknown),
            };
        }
        let context = current
            .as_ref()
            .and_then(|current| current.registry_context_json.as_deref())
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let recorded = context
            .as_ref()
            .filter(|context| context["brocaSend"]["sendId"] == attempt.send_id);
        if let Some(receipt) = recorded.and_then(|context| context["brocaSend"].get("receipt")) {
            if let Ok(response) = serde_json::from_value::<
                prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse,
            >(receipt.clone())
            {
                if !matches!(
                    response,
                    prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Pending { .. }
                ) {
                    return Ok(response);
                }
            }
        }
        let pending = ports
            .store()
            .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
            .and_then(|raw| {
                serde_json::from_str::<prefrontal_base::llm_runner_consumer::RecordedSend>(&raw)
                    .ok()
            });
        let scope = self
            .consult_attempt_scope_ready(ports, root, attempt)
            .await?;
        let pending = pending.map(|mut pending| {
            if let Some(scope) = scope.as_ref() {
                pending.scope =
                    Some(prefrontal_base::llm_runner_consumer::RecordedScope::capture(scope));
            }
            pending
        });
        let response = if let Some(pending) = pending.as_ref() {
            prefrontal_base::bus::broca_run_events::read_as(
                "consult_send",
                consumer.follow_send(
                    root,
                    &attempt.session_id,
                    &attempt.send_id,
                    Some(pending),
                    None,
                ),
            )
            .await?
        } else {
            let frozen = match frozen.filter(|frozen| {
                !frozen.send_payload_json.is_empty()
                    && current
                        .as_ref()
                        .is_some_and(|current| current.payload_digest == frozen.payload_digest)
            }) {
                Some(frozen) => std::borrow::Cow::Borrowed(frozen.send_payload_json.as_str()),
                None => std::borrow::Cow::Owned(
                    ports
                        .store()
                        .get_llm_attempt_payload(&attempt.attempt_id)
                        .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
                        .unwrap_or_else(|| attempt.send_payload_json.clone()),
                ),
            };
            let frozen = ports
                .repository_session_payload(root, consumer, attempt, &frozen)
                .await
                .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
            prefrontal_base::bus::broca_run_events::read_as(
                "consult_send",
                consumer.follow_frozen_send_in(root, &attempt.session_id, &frozen, scope.as_ref()),
            )
            .await?
        };
        if self.names_catalog_refusal(&response) {
            // The hold keeps the send's own receipt, and its request is still needed.
            return Ok(response);
        }
        self.record_consult_send_receipt(ports, root, consumer, attempt, &response)
            .await?;
        if matches!(
            response,
            prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Unknown
        ) {
            ports
                .store()
                .record_attempt_unknown_send(&attempt.attempt_id)
                .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
        }
        Ok(response)
    }

    pub async fn follow_attempt_reply_repair(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
    ) -> Result<prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse, LlmRunnerConsumerError>
    {
        let (marker_key, marker) = consult_continuation_marker(attempt)
            .ok_or_else(|| LlmRunnerConsumerError::Message("missing reply-repair claim".into()))?;
        let held = prepared_send::saved_runner_receipt(attempt)
            .filter(|reply| reply.runner_wait().is_some());
        // An `unknown` receipt is not an outcome: the runner may have taken this turn.
        // Ask about the same send again. Only a runner that says it has no record of the
        // send gets it once more, under the same ID, so a turn it does know never runs
        // twice. Nothing is sent again for a seat that is being stopped or has ended.
        let mut delivery_uncertain = false;
        if let Some(receipt) = marker.get("receipt") {
            match serde_json::from_value::<
                prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse,
            >(receipt.clone())
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
            {
                prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Pending { .. } => {}
                prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Unknown => {
                    delivery_uncertain = true;
                }
                response => return Ok(response),
            }
        }
        let mut recorded: prefrontal_base::llm_runner_consumer::RecordedSend =
            serde_json::from_value(marker["request"].clone())
                .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
        if let Some(scope) = self
            .consult_attempt_scope_ready(ports, root, attempt)
            .await?
        {
            recorded.scope =
                Some(prefrontal_base::llm_runner_consumer::RecordedScope::capture(&scope));
        }
        // The claim precedes dispatch, so a missing send can mean core stopped
        // before sending it. An unknown_send error permits dispatch under the
        // saved ID; Broca's unknown receipt cannot prove non-delivery.
        let response = match prefrontal_base::bus::broca_run_events::read_as(
            "consult_send",
            consumer.read_send_status_once(
                root,
                &attempt.session_id,
                recorded.scope.as_ref(),
                &recorded.send_id,
            ),
        )
        .await
        {
            Ok(Some(prefrontal_base::llm_runner_consumer::LlmRunnerSendFollow::Reply(reply)))
                if held.is_none() || reply.response.updates_runner_owned_send() =>
            {
                reply.response
            }
            Ok(answer)
                if delivery_uncertain
                    && (attempt.state != LlmAttemptState::Sent
                        || !matches!(
                            answer,
                            Some(
                                prefrontal_base::llm_runner_consumer::LlmRunnerSendFollow::UnknownSend
                            )
                        )) =>
            {
                return Ok(prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Unknown)
            }
            Ok(
                Some(prefrontal_base::llm_runner_consumer::LlmRunnerSendFollow::UnknownSend) | None,
            ) if held.is_none() => consumer
                .send_recorded(root, &attempt.session_id, &recorded)
                .await
                .inspect_err(|error| {
                    if error.is_final_send_unknown() {
                        self.end_unknown_seat(ports, attempt, now_ms());
                    } else {
                        self.settle_continuation_account_refusal(ports, attempt, error, now_ms());
                    }
                })?,
            Err(error) if error.is_final_send_unknown() => {
                self.end_unknown_seat(ports, attempt, now_ms());
                return Err(error);
            }
            _ if held.is_some() => return Ok(held.expect("saved runner wait")),
            Err(error) => return Err(error),
            _ => {
                return Err(LlmRunnerConsumerError::Message(
                    "reply-repair status read timed out".into(),
                ))
            }
        };
        if self.names_catalog_refusal(&response) {
            return Ok(response);
        }
        // Save a Pending receipt for a later status check, rather than
        // turning a bounded receipt wait into a permanently cached Unknown.
        ports
            .store()
            .record_spec_merge_continuation_receipt(
                &attempt.attempt_id,
                marker_key,
                &recorded.send_id,
                &serde_json::to_string(&response).expect("send receipt serializes"),
            )
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
        Ok(response)
    }

    pub(crate) fn settle_continuation_account_refusal(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        error: &LlmRunnerConsumerError,
        now: i64,
    ) -> bool {
        let Some(evidence) = review_reseat::account_send_refusal(error) else {
            return false;
        };
        if attempt_write_applied(
            &attempt.attempt_id,
            "record continuation account refusal",
            ports.store().reject_llm_attempt_reply(
                &attempt.attempt_id,
                &json!({"code": evidence["code"], "provider": evidence}).to_string(),
                None,
                now,
            ),
        ) {
            self.kick_consult(ports, attempt.consult_id.clone());
        }
        true
    }

    /// Scoped seats wait for the owning agent's scope and the daemon's
    /// acknowledgement before sending, including after recovery.
    pub async fn consult_attempt_scope_ready(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        attempt: &LlmAttemptRecord,
    ) -> Result<Option<subc_client_rs::ScopeSelector>, LlmRunnerConsumerError> {
        if !repository_session::needs_scope(attempt) {
            return Ok(None);
        }
        if !repository_session::scope_marked(&repository_session::context(attempt))
            && !ports
                .store()
                .attempt_has_scope_owner(&attempt.attempt_id)
                .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
        {
            return Ok(None);
        }
        let row = ports
            .store()
            .register_attempt_session_scope_at(
                &attempt.attempt_id,
                &root.to_string_lossy(),
                now_ms(),
            )
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
            .ok_or_else(|| {
                LlmRunnerConsumerError::Message("send_scope_owner_unavailable".into())
            })?;
        let synced = prefrontal_base::scope_owner::wait_scope_held(
            &row.scope_ref,
            row.scope_epoch,
            prefrontal_base::scope_owner::SCOPE_SYNC_WAIT,
        )
        .await;
        // Stand-in transports have no daemon. Production always waits for
        // the daemon's acknowledgement before opening the scoped route.
        let synced = if prefrontal_base::test_mode::active() {
            match synced {
                Err(prefrontal_base::scope_owner::ScopeWaitError::NoOwner) => Ok(()),
                other => other,
            }
        } else {
            synced
        };
        synced.map_err(|error| {
            LlmRunnerConsumerError::Message(format!(
                "{}: {error}",
                prefrontal_base::scope_owner::SEND_SCOPE_NOT_SYNCED
            ))
        })?;
        prefrontal_base::outbound_scope::core_scope_selector(
            &row.scope_ref,
            row.scope_epoch,
            &prefrontal_base::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID)
                .attributes,
            &Self::consult_worker_placement(attempt).module,
        )
        .map(Some)
        .map_err(|error| LlmRunnerConsumerError::Message(error.message()))
    }

    pub async fn record_consult_send_receipt(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        response: &prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse,
    ) -> Result<(), LlmRunnerConsumerError> {
        let pending = if matches!(
            response,
            prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Pending { .. }
        ) {
            consumer
                .pending_raw_send(root, &attempt.session_id, &attempt.send_id)
                .await
        } else {
            None
        };
        let pending = pending.map(|mut pending| {
            if let Ok(Some(scope)) =
                repository_session::stored_selector(ports.store(), &attempt.session_id)
            {
                pending.scope =
                    Some(prefrontal_base::llm_runner_consumer::RecordedScope::capture(&scope));
            }
            pending
        });
        let pending = if matches!(
            response,
            prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Pending { .. }
        ) {
            pending
                .map(|request| serde_json::to_string(&request).expect("recorded send serializes"))
                .or(ports
                    .store()
                    .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
                    .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?)
        } else {
            None
        };
        // Keep this send's admission-reporting choice after its replay body is
        // no longer needed. Later runner advertisements must not change who
        // reports its back-offs.
        let admission = ports
            .store()
            .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
            .filter(|raw| {
                serde_json::from_str::<prefrontal_base::llm_runner_consumer::AdmissionSend>(raw)
                    .ok()
                    .is_some_and(|send| send.recorded.send_id == attempt.send_id)
            });
        let holder = admission
            .as_deref()
            .and_then(|raw| {
                serde_json::from_str::<prefrontal_base::llm_runner_consumer::AdmissionSend>(raw)
                    .ok()
            })
            .map(|send| json!({"reportsAdmissions": send.reports_admissions()}).to_string());
        let pending = if matches!(
            response,
            prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::Pending { .. }
        ) {
            admission.or(pending)
        } else {
            None
        };
        let saved = ports
            .store()
            .record_attempt_broca_receipt_with_admission_holder(
                &attempt.attempt_id,
                &attempt.send_id,
                &serde_json::to_string(response).expect("send receipt serializes"),
                pending.as_deref(),
                holder.as_deref(),
            )
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
        if !saved {
            return Err(LlmRunnerConsumerError::Message(
                "consult send identity changed before its receipt was recorded".into(),
            ));
        }
        Ok(())
    }

    pub async fn consult_send_status(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        script: Option<&ConsultProbeScript>,
        attempt: &LlmAttemptRecord,
    ) -> Result<LlmRunnerStatusSnapshot, LlmRunnerConsumerError> {
        if let Some(script) = script {
            return self
                .consult_attempt_run_status(
                    ports,
                    root,
                    consumer,
                    Some(script),
                    &attempt.session_id,
                    script.status.run_id.as_deref().or(script
                        .read
                        .lineage_state
                        .last_run_id
                        .as_deref()),
                )
                .await;
        }
        let consumer =
            consumer.ok_or_else(|| LlmRunnerConsumerError::Message("no runner consumer".into()))?;
        let response = match self
            .follow_consult_attempt(ports, root, consumer, attempt)
            .await
        {
            Err(error) if error.is_final_send_unknown() => {
                self.end_unknown_seat(ports, attempt, now_ms());
                return Err(error);
            }
            Err(error)
                if attempt_runner_continuation_marker(attempt).is_some()
                    && run_status_error_shows_session_gone(&error) =>
            {
                return Ok(LlmRunnerStatusSnapshot {
                    state: Some(LlmRunnerLineageRunState::Unknown),
                    ..Default::default()
                });
            }
            response => response?,
        };
        if matches!(&response, prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered { reason } if reason == "host_refused")
        {
            return Ok(LlmRunnerStatusSnapshot {
                state: Some(LlmRunnerLineageRunState::Error),
                error: Some(json!({"code":"host_refused", "class":"host_refused"})),
                ..Default::default()
            });
        }
        if let Some(wait) = response.spending_wait_not_delivered() {
            return Ok(LlmRunnerStatusSnapshot {
                state: Some(LlmRunnerLineageRunState::Error),
                error: Some(json!({"code":wait.code(),
                    "send_outcome":"not_delivered"})),
                ..Default::default()
            });
        }
        let status = match response.run_id() {
            Some(run) => {
                let status = self
                    .consult_attempt_run_status(
                        ports,
                        root,
                        Some(consumer),
                        None,
                        &attempt.session_id,
                        Some(run),
                    )
                    .await;
                if status
                    .as_ref()
                    .is_err_and(|error| !run_status_error_shows_session_gone(error))
                {
                    // During runner recovery run.status can be unavailable while
                    // session history already records the interrupted run. Require
                    // the delivered run's identity before trusting that history.
                    let scope =
                        repository_session::stored_selector(ports.store(), &attempt.session_id)?;
                    if let Ok(read) = prefrontal_base::bus::broca_run_events::read_as(
                        "consult_poll",
                        consumer.read_snapshot_in(root, &attempt.session_id, scope.as_ref()),
                    )
                    .await
                    {
                        if read.lineage_state.last_run_id.as_deref() == Some(run)
                            && read.lineage_state.state
                                == Some(LlmRunnerLineageRunState::Interrupted)
                        {
                            return Ok(LlmRunnerStatusSnapshot {
                                run_id: Some(run.into()),
                                state: Some(LlmRunnerLineageRunState::Interrupted),
                                ..Default::default()
                            });
                        }
                    }
                }
                status
            }
            None => Ok(LlmRunnerStatusSnapshot {
                send_wait: response.runner_wait().cloned(),
                state: matches!(
                    response,
                    prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered { .. }
                )
                .then_some(LlmRunnerLineageRunState::Unknown),
                ..Default::default()
            }),
        };
        match status {
            Err(error)
                if attempt_runner_continuation_marker(attempt).is_some()
                    && run_status_error_shows_session_gone(&error) =>
            {
                Ok(LlmRunnerStatusSnapshot {
                    state: Some(LlmRunnerLineageRunState::Unknown),
                    ..Default::default()
                })
            }
            status => status,
        }
    }

    pub fn create_canceling_grace_replacement(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        predecessor: &LlmAttemptRecord,
        error_json: &str,
        now: i64,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        self.create_same_strike_replacement(ports, consult, predecessor, error_json, now, None)
    }

    pub fn create_same_strike_replacement(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        predecessor: &LlmAttemptRecord,
        error_json: &str,
        now: i64,
        provider_retry_at: Option<i64>,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        let frozen_payload = ports
            .store()
            .get_llm_attempt_payload(&predecessor.attempt_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::corrupt(format!(
                    "frozen payload is missing for attempt {}",
                    predecessor.attempt_id
                ))
            })?;
        let attempt_id = next_replacement_attempt_id(&predecessor.attempt_id);
        let session_id = format!("consult-{}", attempt_id.replace(':', "-"));
        let send_id = format!("send-{attempt_id}");
        let mut payload: Value = serde_json::from_str(&frozen_payload)
            .map_err(|error| ManagerOpError::corrupt(format!("frozen payload: {error}")))?;
        let context = carry_block::strip(&mut payload, predecessor)?;
        payload["session_class"] = json!(Self::session_class_for_consult(consult.kind).as_str());
        let mut registry_context_json =
            seat_retry_in_fresh_session(predecessor, &mut payload, context);
        let routing_wait =
            prefrontal_base::routing_wait::RoutingWait::from_error_json(Some(error_json));
        if let Some(wait) = &routing_wait {
            let mut context = registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .unwrap_or_else(|| json!({}));
            context["routingWaitBudget"] = json!(wait);
            registry_context_json = Some(context.to_string());
        }
        payload["send_id"] = json!(send_id);
        // The store copies the stopped run's record to this replacement in the same
        // transaction that inserts it, so the new run is shown those items again.
        let registry_context_json = carry_block::append(
            ports.store(),
            &mut payload,
            predecessor,
            registry_context_json,
        )?;
        let send_payload_json = payload.to_string();
        let registry_context_json = repository_session::mark_new(
            consult.kind,
            predecessor.phase,
            &predecessor.subject_key,
            &payload,
            registry_context_json,
        )?;
        let replacement = PrepareLlmAttemptInput {
            attempt_id,
            consult_id: consult.consult_id.clone(),
            phase: predecessor.phase,
            round: predecessor.round,
            subject_key: predecessor.subject_key.clone(),
            attempt_n: predecessor.attempt_n,
            input_evidence_watermark: predecessor.input_evidence_watermark,
            payload_digest: payload_digest(&send_payload_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
            send_payload_json,
            registry_context_json,
            session_id,
            send_id,
            next_action_at: provider_retry_at.unwrap_or(now),
        };
        let outcome = if provider_retry_at.is_some() && predecessor.state == LlmAttemptState::Failed
        {
            ports
                .store()
                .retry_failed_provider_attempt(&predecessor.attempt_id, &replacement, now)
        } else {
            ports.store().replace_canceling_after_grace(
                &predecessor.attempt_id,
                &replacement,
                error_json,
                now,
            )
        };
        match outcome {
            Ok(FenceOutcome::Applied(replacement)) => Ok(Some(replacement)),
            Ok(FenceOutcome::Lost) => Ok(None),
            Err(error) => Err(ManagerOpError::store(error)),
        }
    }

    pub fn resolve_canceling_after_grace(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        predecessor: &LlmAttemptRecord,
        error_json: &str,
        now: i64,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        // A replacement re-sends the FROZEN payload. When the provider already refused
        // that exact payload with a permanent-class error (a 400 on the request shape,
        // an unsupported parameter), replaying it can only produce the same refusal
        // and postpone recovery on every grace interval.
        // Permanent refusals re-enter the phase ladder, which reroutes or terminalizes.
        let error = serde_json::from_str::<Value>(error_json).unwrap_or_default();
        let code = error["code"].as_str();
        let interrupted =
            code == Some(prefrontal_base::worker_liveness::INTERRUPTED_RUN_GRACE_CODE);
        let resolution = if send_block::exhausted_send_block_in_cancellation(predecessor) {
            // Cancellation can still recover a late result. If it doesn't, choose a
            // new route instead of sending the same blocked payload again.
            Some(CancelGraceResolution::ReenterPhaseLadder)
        } else if !interrupted
            && consult.kind == ConsultKind::Spec
            && predecessor.phase == ConsultPhase::Gather
            && spec_gather_retryable_failure(predecessor)
        {
            Some(CancelGraceResolution::ReenterPhaseLadder)
        } else if provider_error_is_permanent(predecessor.error_json.as_deref()) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] cancel-grace: {} on {}; failing the attempt instead of replaying the frozen payload",
                permanent_attempt_error_log_label(predecessor.error_json.as_deref()),
                predecessor.attempt_id
            );
            Some(CancelGraceResolution::ReenterPhaseLadder)
        } else if self.grace_replay_is_exhausted(ports, &predecessor.attempt_id, error_json)? {
            if !interrupted {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] cancel-grace: {} finished without a result twice on the same payload; re-entering the phase ladder instead of a third replay",
                    predecessor.attempt_id
                );
            }
            Some(CancelGraceResolution::ReenterPhaseLadder)
        } else {
            cancel_grace_resolution(predecessor.phase)
        };
        match resolution {
            Some(CancelGraceResolution::ReplaceAtSameStrike) => self
                .create_canceling_grace_replacement(ports, consult, predecessor, error_json, now),
            Some(CancelGraceResolution::ReenterPhaseLadder) => ports
                .store()
                .fail_canceling_after_grace(&predecessor.attempt_id, error_json, now)
                .map_err(ManagerOpError::store)
                .map(|outcome| match outcome {
                    FenceOutcome::Applied(attempt) => Some(attempt),
                    FenceOutcome::Lost => None,
                }),
            None => Err(ManagerOpError::corrupt(format!(
                "cancel grace has no resolution for non-attempt phase {}",
                predecessor.phase.token()
            ))),
        }
    }

    /// An interruption spends one replay among replacements of the same numbered
    /// phase attempt. An outage only resets the separate sequence of empty terminal runs.
    pub fn grace_replay_is_exhausted(
        &self,
        ports: &dyn CampaignPorts,
        attempt_id: &str,
        error_json: &str,
    ) -> Result<bool, ManagerOpError> {
        let error = serde_json::from_str::<Value>(error_json).unwrap_or_default();
        let code = error["code"].as_str();
        let interruption = prefrontal_base::worker_liveness::INTERRUPTED_RUN_GRACE_CODE;
        if code == Some(interruption) {
            return ports
                .store()
                .has_same_strike_grace_replay(attempt_id, interruption)
                .map_err(ManagerOpError::store);
        }
        if code != Some(GRACE_DEADLINE_EXHAUSTED_CODE) {
            return Ok(false);
        }
        let prior_expiry = ports
            .store()
            .grace_predecessor_expiry(attempt_id)
            .map_err(ManagerOpError::store)?;
        Ok(prior_expiry
            .and_then(|error| serde_json::from_str::<Value>(&error).ok())
            .is_some_and(|error| error["code"] == GRACE_DEADLINE_EXHAUSTED_CODE))
    }

    pub fn create_consult_successor_on_route(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        predecessor: &LlmAttemptRecord,
        selected: Option<SelectedSuccessorRoute<'_>>,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        if consult_send_is_final_unknown(predecessor)
            || crate::consult::panel_seating::host_refused(predecessor)
        {
            return Ok(None);
        }
        let frozen_payload = ports
            .store()
            .get_llm_attempt_payload(&predecessor.attempt_id)
            .map_err(|error| ManagerOpError::store(error))?
            .ok_or_else(|| {
                ManagerOpError::corrupt(format!(
                    "frozen payload is missing for attempt {}",
                    predecessor.attempt_id
                ))
            })?;
        let mut frozen_payload = frozen_payload;
        let mut predecessor = predecessor.clone();
        if crate::consult::panel_seating::output_exhausted(&predecessor) && selected.is_none() {
            let error: Value =
                serde_json::from_str(predecessor.error_json.as_deref().unwrap_or("{}"))
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            if error["recovery"]["action"] != "reasoning_step_down" {
                return Ok(None);
            }
            let variant = error["recovery"]["to_variant"].as_str().ok_or_else(|| {
                ManagerOpError::corrupt("output exhaustion step-down has no variant")
            })?;
            let mut payload: Value = serde_json::from_str(&frozen_payload)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            payload["model"]["variant"] = json!(variant);
            frozen_payload = payload.to_string();
            let mut context = predecessor
                .registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .unwrap_or_else(|| json!({}));
            context["outputExhaustionRecovery"] = error["recovery"].clone();
            if context["member"]["promptParams"].is_object() {
                context["member"]["promptParams"]["variant"] = json!(variant);
            }
            predecessor.registry_context_json = Some(context.to_string());
        }
        self.create_consult_successor_with_payload(
            ports,
            consult,
            &predecessor,
            &frozen_payload,
            selected,
        )
    }

    pub fn create_consult_successor_with_payload(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        predecessor: &LlmAttemptRecord,
        frozen_payload: &str,
        selected: Option<SelectedSuccessorRoute<'_>>,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        let attempt_n = predecessor.attempt_n + 1;
        let spend_wait = selected.is_none() && super::spend_recovery::was_refused(predecessor);
        let continue_at_spend_limit =
            spend_wait && super::spend_recovery::delivered_before_refusal(predecessor);
        let readmit_spend_wait = spend_wait
            && repository_session::context(predecessor)["spendDecisionExpiresAtMs"]
                .as_i64()
                .is_none_or(|expires| expires <= now_ms());
        if predecessor
            .error_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|v| v.get("code").and_then(Value::as_str).map(str::to_owned))
            .is_some_and(|code| prefrontal_base::routing_wait::account_refusal_code(&code))
        {
            return Ok(None);
        }
        let attempt_id = consult_attempt_id(
            &consult.consult_id,
            predecessor.phase,
            predecessor.round,
            &predecessor.subject_key,
            attempt_n,
        );
        let session_id = if continue_at_spend_limit {
            predecessor.session_id.clone()
        } else {
            format!("consult-{}", attempt_id.replace(':', "-"))
        };
        let send_id = format!("send-{attempt_id}");
        let mut payload: Value = serde_json::from_str(frozen_payload)
            .map_err(|error| ManagerOpError::corrupt(format!("frozen payload: {error}")))?;
        let context = carry_block::strip(&mut payload, predecessor)?;
        payload["session_class"] = json!(Self::session_class_for_consult(consult.kind).as_str());
        let predecessor_context = if continue_at_spend_limit {
            use crate::consult::seat_prompt::{restore_fresh_session_form, SEAT_FRESH_SESSION_KEY};
            restore_fresh_session_form(&mut payload);
            // If the system text, tools or grants change, a new session needs
            // the full prompt instead of only the continuation message.
            let fresh = (predecessor.phase == ConsultPhase::Fanout
                && member_slot(&predecessor.subject_key).is_some())
            .then(|| {
                json!({
                    "prompt": payload["prompt"],
                    "system": payload["system"],
                    "tools": payload["tools"],
                    "conversation_key": payload["conversation_key"],
                    "continues_attempt_id": predecessor.attempt_id,
                    "continues_send_id": predecessor.send_id,
                })
            });
            payload = crate::consult::harvest::same_session_payload(
                &payload.to_string(),
                "Your last step was stopped at a spending limit. Go on where you stopped and finish your reply. Everything above still counts, and what you already recorded is saved, so don't record it again.",
            )
            .map_err(ManagerOpError::corrupt)?;
            if let Some(fresh) = fresh {
                payload[SEAT_FRESH_SESSION_KEY] = fresh;
            }
            let mut context: Value = context
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_else(|| json!({}));
            repository_session::inherit_session(&mut context, predecessor);
            Some(context.to_string())
        } else {
            seat_retry_in_fresh_session(predecessor, &mut payload, context)
        };
        if readmit_spend_wait {
            let fields = payload.as_object_mut().expect("frozen send is an object");
            fields.remove("route_decision_id");
            fields.remove("account_route");
        }
        payload["send_id"] = json!(send_id);
        prefrontal_base::llm_runner_consumer::send_policy::remove_model_limits(&mut payload);
        if let Some(selected) = selected {
            let (provider, model) = split_route_key(selected.route_key)?;
            // A later send in this attempt's session, such as a repair of its reply, copies
            // these members, so they must name this route's decision and not the last one's.
            payload["route_decision_id"] = json!(selected.decision_id);
            payload
                .as_object_mut()
                .expect("frozen send is an object")
                .remove("account_route");
            let spend_field =
                prefrontal_base::llm_runner_consumer::spend_limit::ON_SPEND_LIMIT_FIELD;
            if selected.prompt_params[super::spend_recovery::REFUSE_SPEND] == true {
                payload[spend_field] = json!("refuse");
            } else {
                payload
                    .as_object_mut()
                    .expect("frozen send is an object")
                    .remove(spend_field);
            }
            if selected.prompt_params[super::spend_recovery::RESTRICTED_SEAT] == true {
                prefrontal_base::llm_runner_consumer::attach_routing_send(
                    &mut payload,
                    selected.decision_id,
                    &provider,
                    &model,
                );
            }
            payload
                .as_object_mut()
                .expect("frozen send is an object")
                .remove("service_tier");
            if let Some(tier) = selected
                .prompt_params
                .get("service_tier_chosen")
                .and_then(Value::as_str)
                .filter(|tier| matches!(*tier, "fast" | "ultrafast"))
            {
                payload["service_tier"] = json!(tier);
            }
            // A different route must not inherit the predecessor's credential.
            payload
                .as_object_mut()
                .expect("frozen send is an object")
                .remove("auth");
            payload["model"] = selected
                .prompt_params
                .get("runner")
                .cloned()
                .unwrap_or_else(|| {
                    json!(prefrontal_base::routing_wire::RunnerModel::broca(
                        provider,
                        model,
                        selected
                            .prompt_params
                            .get("variant")
                            .and_then(Value::as_str)
                    ))
                });
            let generation = consult_generation_config(selected.prompt_params);
            payload["generation"] = generation;
            // The generation config and the prompt-cache request both depend on the
            // route, so a rerouted successor rebuilds them exactly as a first attempt on
            // that route would. Copying them from the predecessor sent Anthropic's
            // explicit cache TTL to OpenAI, which Broca refuses at admission.
            apply_route_dependent_payload_members(
                &mut payload,
                consult.kind,
                predecessor.phase,
                &predecessor.subject_key,
                selected.route_key,
            );
        }
        if predecessor.phase == ConsultPhase::Merge
            && attempt_error_code(predecessor).as_deref() == Some("aggregator_assessment_reask")
            && attempt_n == 2
        {
            let prior_prompt = payload
                .get("prompt")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let rejection = predecessor
                .error_json
                .as_deref()
                .unwrap_or("convergence assessment was inconsistent");
            payload["prompt"] = json!(format!(
                "{prior_prompt}\n\nCONVERGENCE ASSESSMENT REFUSED\n{rejection}\nCorrect the convergence_assessment and return the complete skeleton reply once."
            ));
        }
        const FENCE_CITATION_REFUSED: &str =
            prefrontal_core::campaign::spec::SlicePlanRejectionClass::FenceCitationRefused.token();
        if predecessor.phase == ConsultPhase::Merge
            && matches!(
                attempt_error_code(predecessor).as_deref(),
                Some("spec_evidence_unresolved" | FENCE_CITATION_REFUSED)
            )
        {
            let prior_prompt = payload
                .get("prompt")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let rejection = predecessor.error_json.as_deref().unwrap_or_default();
            payload["prompt"] = json!(format!(
                "{prior_prompt}\n\n{rejection}\nReword or remove the unresolved citations, emit complete replacement section bodies, and return the complete skeleton reply once."
            ));
        }
        // A merge refused only for its chair_supply ids keeps its fold: the successor
        // is asked for the corrected id list alone, with the prompt the harvest built
        // from this round's findings, and its answer is merged back into the rejected
        // reply and that attempt's emitted sections.
        if predecessor.phase == ConsultPhase::Merge
            && attempt_error_code(predecessor).as_deref() == Some(SPEC_CHAIR_SUPPLY_REASK_CODE)
        {
            let correction_prompt = predecessor
                .error_json
                .as_deref()
                .and_then(|error| serde_json::from_str::<Value>(error).ok())
                .and_then(|error| {
                    error
                        .get("prompt")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "chair_supply re-ask {} carries no correction prompt",
                        predecessor.attempt_id
                    ))
                })?;
            payload["prompt"] = json!(correction_prompt);
        }
        // A predecessor whose submit_result input failed Broca's schema validation was
        // refused without being decoded; its retry is the repair re-ask, so it is told what
        // Broca found wrong instead of being sent the same prompt that produced the shape.
        if let Some((detail, prior_prompt)) =
            prefrontal_base::structured_output::recorded_invalid_submission(
                predecessor.error_json.as_deref(),
            )
            .zip(
                payload
                    .get("prompt")
                    .and_then(Value::as_str)
                    .map(str::to_string),
            )
        {
            payload["prompt"] = json!(format!(
                "{prior_prompt}\n\n{}",
                prefrontal_base::structured_output::invalid_submission_reask(&detail)
            ));
        }
        let carry_recorded_items = selected.is_none();
        let predecessor_context = if carry_recorded_items && !continue_at_spend_limit {
            carry_block::append(
                ports.store(),
                &mut payload,
                predecessor,
                predecessor_context,
            )?
        } else {
            predecessor_context
        };
        let send_payload_json = payload.to_string();
        let now = now_ms();
        // A reselected successor stamps the decision that chose its route, replacing
        // the predecessor's. A successor that replays the frozen route inherits the
        // predecessor's context, decision id included; the store then carries the
        // predecessor's report receipt forward so one decision is reported once.
        let registry_context_json = selected
            .and_then(|selected| {
                route_metadata_json(
                    predecessor_context.clone(),
                    selected.route_key,
                    selected.capacity_key,
                    Some(selected.decision_id),
                    selected.decision_surface,
                    selected.prompt_params["project_id"].as_str(),
                )
            })
            .or(predecessor_context);
        let registry_context_json = if continue_at_spend_limit {
            registry_context_json
        } else {
            repository_session::mark_new(
                consult.kind,
                predecessor.phase,
                &predecessor.subject_key,
                &payload,
                registry_context_json,
            )?
        };
        let registry_context_json = if spend_wait {
            let mut context: Value = registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_else(|| json!({}));
            context["spendWaitPredecessor"] = json!(predecessor.attempt_id);
            let fields = context
                .as_object_mut()
                .expect("frozen send context is an object");
            fields.remove("brocaSend");
            if readmit_spend_wait {
                fields.remove("decisionId");
                fields.remove("decisionID");
            }
            Some(context.to_string())
        } else if selected.is_some_and(|route| {
            route.prompt_params[super::spend_recovery::RESTRICTED_SEAT] == true
        }) {
            let mut context: Value = registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_else(|| json!({}));
            context[super::spend_recovery::RESTRICTED_SEAT] = json!(true);
            if let Some(fields) = context.as_object_mut() {
                fields.remove("brocaSend");
            }
            if let Some(variant) = selected.and_then(|route| route.prompt_params.get("variant")) {
                context["spendVariant"] = variant.clone();
            }
            Some(context.to_string())
        } else {
            registry_context_json
        };
        let input = PrepareLlmAttemptInput {
            attempt_id,
            consult_id: consult.consult_id.clone(),
            phase: predecessor.phase,
            round: predecessor.round,
            subject_key: predecessor.subject_key.clone(),
            attempt_n,
            input_evidence_watermark: predecessor.input_evidence_watermark,
            payload_digest: payload_digest(&send_payload_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
            send_payload_json,
            registry_context_json,
            session_id,
            send_id,
            next_action_at: now,
        };
        ports
            .store()
            .create_successor(&predecessor.attempt_id, &input, carry_recorded_items, now)
            .map_err(|error| ManagerOpError::store(error))
    }

    pub fn settle_rate_limited_consult_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        if !attempt_write_applied(
            &attempt.attempt_id,
            "begin_canceling",
            ports.store().begin_canceling(attempt, now),
        ) {
            return false;
        }
        attempt_write_applied(
            &attempt.attempt_id,
            "mark_cancel_attempted",
            ports.store().mark_cancel_attempted(
                &attempt.attempt_id,
                now.saturating_add(CONSULT_CANCEL_GRACE_MS),
                now + 1_000,
                now,
            ),
        );
        let settled = ports
            .store()
            .settle_canceling(&attempt.attempt_id, ProbeDisposition::Unknown, now)
            .is_ok();
        self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
        settled
    }

    /// Settle a prepared attempt whose `session.send` Broca answered with an error.
    ///
    /// A runner's refusal is decided by its code alone
    /// ([`crate::llm_runner_consumer::is_permanent_send_refusal`]). A final refusal fails
    /// the attempt at once, with the refusal's code recorded, so the next attempt can use a different route
    /// instead of repeating the same refusal. An account-wait code holds a routing wait. A
    /// retryable code, a run paused by the runner and errors that are not runner refusals
    /// (transport failures, a daemon route refusal) keep their handling: a typed rate
    /// limit settles through the rate-limit path, anything else keeps the backoff.
    pub async fn settle_failed_consult_send(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        attempt_for_send: &LlmAttemptRecord,
        error: prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError,
        now: i64,
    ) {
        use prefrontal_base::llm_runner_consumer::refusal_rule::{
            spending_placement_consumer_error, SPENDING_PLACEMENT_CHANGED,
        };
        use prefrontal_base::llm_runner_consumer::{
            refusal_rule::session_release_deadline, session_retention::SESSION_RELEASED,
            LlmRunnerConsumerError, SpendingWait, OP_SESSION_SEND,
        };
        let wait = match &error {
            LlmRunnerConsumerError::Module { method, code, .. } if method == OP_SESSION_SEND => {
                SpendingWait::from_code(code)
            }
            _ => None,
        };
        if let Some(wait) = wait {
            self.settle_consult_spending_wait(ports.as_ref(), attempt_for_send, wait, now);
            return;
        }
        if spending_placement_consumer_error(&error) {
            tracing::warn!(attempt_id = %attempt.attempt_id, ?error, "consult stopped before spending approval could be reused");
            let failure = json!({"code": SPENDING_PLACEMENT_CHANGED});
            if ports
                .store()
                .fail_llm_attempt_send(&attempt.attempt_id, &failure.to_string(), now)
                .is_ok()
            {
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            }
            return;
        }
        let mut release_retry_exhausted = false;
        if let LlmRunnerConsumerError::Module {
            method,
            code,
            detail,
            ..
        } = &error
        {
            if method == OP_SESSION_SEND && code == SESSION_RELEASED {
                release_retry_exhausted = session_release_retry_at(attempt).is_some();
                if !release_retry_exhausted {
                    if let Some(delete_after_ms) = session_release_deadline(code, detail.as_ref()) {
                        attempt_write_applied(
                            &attempt.attempt_id,
                            "defer_llm_attempt_for_session_release",
                            ports.store().defer_llm_attempt_for_session_release(
                                &attempt.attempt_id,
                                delete_after_ms,
                            ),
                        );
                        return;
                    }
                }
            }
        }
        let pre_start_refusal = review_reseat::review_seat(attempt)
            .then(|| review_reseat::send_refusal(&error))
            .flatten();
        let prior_wait = prefrontal_base::routing_wait::RoutingWait::from_error_json(
            attempt.error_json.as_deref(),
        )
        .or_else(|| {
            prefrontal_base::routing_wait::RoutingWait::from_budget_context(
                attempt.registry_context_json.as_deref(),
            )
        });
        if let prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::Module {
            code,
            detail,
            ..
        } = &error
        {
            let deadline = prior_wait.as_ref().map_or_else(
                || now.saturating_add(prefrontal_base::routing_wait::MAX_ROUTING_WAIT_MS),
                |wait| wait.deadline,
            );
            let provider = consult_route_identity(attempt_for_send)
                .map(|(route, _)| route.split('/').next().unwrap_or("").to_string())
                .unwrap_or_default();
            let recorder = prefrontal_base::routing_cooldown::context_recorder(
                &self.ctx.route_cooldown_recorder,
                attempt.registry_context_json.as_deref(),
            );
            if let Some(mut wait) = prefrontal_base::routing_wait::account_wait_with_routing(
                Some(recorder.as_ref()),
                &provider,
                code,
                detail.as_ref(),
                now,
                deadline,
                attempt.probe_attempts,
            )
            .await
            .filter(|wait| {
                pre_start_refusal.is_none()
                    || wait.reading_resets_at_ms.is_some()
                    || wait.provider_resets_at_ms.is_some()
            })
            .or_else(|| {
                review_reseat::review_seat(attempt)
                    .then(|| {
                        review_reseat::timed_send_route_wait(
                            code,
                            detail.as_ref(),
                            now,
                            deadline,
                            attempt.probe_attempts,
                        )
                    })
                    .flatten()
            }) {
                wait.recheck_consult_account(now);
                if let Some(prior) = prior_wait.as_ref().filter(|prior| {
                    prior.provider_gave_no_reset && wait.provider_resets_at_ms.is_none()
                }) {
                    wait.provider_gave_no_reset = true;
                    wait.reading_resets_at_ms =
                        wait.reading_resets_at_ms.or(prior.reading_resets_at_ms);
                }
                if now >= wait.deadline || wait.retry_at > wait.deadline {
                    let model = frozen_attempt_route_key(attempt_for_send).unwrap_or_default();
                    let error = json!({"code":"route_unavailable_until", "model":model,
                        "retry_at":wait.retry_at, "refusal_code":code, "routingWait":wait,
                        "message":format!("Routing could not admit {model} within this seat's routing wait ({}), so the seat's send failed.", wait.message())}).to_string();
                    attempt_write_applied(
                        &attempt.attempt_id,
                        "fail_llm_attempt_send",
                        ports
                            .store()
                            .fail_llm_attempt_send(&attempt.attempt_id, &error, now),
                    );
                    self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                } else {
                    attempt_write_applied(
                        &attempt.attempt_id,
                        "defer_routing_attempt",
                        ports.store().defer_routing_attempt(
                            &attempt.attempt_id,
                            &wait.error_json(),
                            wait.retry_at,
                        ),
                    );
                    ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
                }
                return;
            }
        }
        if let Some(refusal) = pre_start_refusal {
            let mut evidence = llm_runner_error_value(&error);
            if let prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::Module {
                detail: Some(detail),
                ..
            } = &error
            {
                evidence["provider"] = detail.clone();
            }
            refusal.record(&mut evidence);
            attempt_write_applied(
                &attempt.attempt_id,
                "fail refused review seat send",
                ports.store().fail_llm_attempt_send(
                    &attempt.attempt_id,
                    &evidence.to_string(),
                    now,
                ),
            );
            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            return;
        }
        if matches!(
            error,
            prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::RunPaused(_)
        ) {
            let error_json = llm_runner_error_value(&error).to_string();
            if ports
                .store()
                .fail_llm_attempt_send(&attempt.attempt_id, &error_json, now)
                .is_ok()
            {
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            }
            return;
        }
        if release_retry_exhausted
            || prefrontal_base::llm_runner_consumer::is_permanent_send_refusal(&error)
        {
            let mut error_json = json!({
                "code": "deterministic_send_rejection",
                "detail": error.to_string(),
            });
            if let prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::Module {
                code,
                ..
            } = &error
            {
                error_json["broca_code"] = json!(code);
            }
            if attempt.phase == ConsultPhase::Gather
                && ports
                    .store()
                    .get_consult(&attempt.consult_id)
                    .ok()
                    .flatten()
                    .is_some_and(|consult| consult.kind == ConsultKind::Spec)
            {
                error_json["provider"] = spec_gather_runner_error(&error);
            } else if let Some(evidence) = review_reseat::account_send_refusal(&error) {
                error_json["provider"] = evidence;
            }
            if let Some(code) =
                prefrontal_base::llm_runner_consumer::permanent_open_refusal_code(&error)
            {
                error_json["permanent_open_refusal"] = json!(code);
            }
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: prepared consult attempt {} failed without retry: the runner refused the send in a way resending the same payload cannot fix: {error}",
                attempt.attempt_id
            );
            if ports
                .store()
                .fail_llm_attempt_send(&attempt.attempt_id, &error_json.to_string(), now)
                .is_ok()
            {
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            }
            return;
        }
        let structured_error = llm_runner_error_value(&error);
        if self
            .capture_consult_cooldown_sources(
                ports.as_ref(),
                attempt_for_send,
                Some(&structured_error),
                now,
            )
            .await
            .is_some()
        {
            // Classification, not the recorder's transport result, decides
            // whether a terminal send failure may settle immediately.
            self.settle_rate_limited_consult_attempt(ports.clone(), attempt, now);
            return;
        }
        let delay = 1_000_i64.saturating_mul(1_i64 << attempt.probe_attempts.min(6));
        let retry_at = now.saturating_add(delay);
        log_prepared_attempt_deferred(
            attempt,
            retry_at,
            &format!("The runner refused the send: {structured_error}"),
        );
        attempt_write_applied(
            &attempt.attempt_id,
            "reschedule_llm_attempt",
            ports
                .store()
                .reschedule_llm_attempt(&attempt.attempt_id, retry_at, now),
        );
    }

    /// A terminal account-limit or capacity failure cannot be retried with its old send id.
    /// Settle it and prepare a new episode on the same model, carrying the
    /// original budget through recovery. A named account gets a fresh admission
    /// immediately; only a refusal of that admission establishes a pool wait.
    ///
    /// Returns whether this path took the attempt. Until the attempt is settled it has
    /// not: a failed write there returns `false`, so the caller's ordinary terminal
    /// handling still settles the run instead of leaving it half-recorded behind a
    /// `true`. Once it is settled, a replacement that cannot be created or deferred is
    /// logged and the phase ladder replaces the failed attempt as it would any other.
    pub async fn schedule_account_limited_consult_episode(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        error: &Value,
        now: i64,
    ) -> bool {
        let Some(consult) = ports
            .store()
            .get_consult(&attempt.consult_id)
            .ok()
            .flatten()
        else {
            return false;
        };
        let prior = prefrontal_base::routing_wait::RoutingWait::from_budget_context(
            attempt.registry_context_json.as_deref(),
        )
        .or_else(|| {
            prefrontal_base::routing_wait::RoutingWait::from_error_json(
                attempt.error_json.as_deref(),
            )
        });
        let deadline = prior.as_ref().map_or_else(
            || now.saturating_add(prefrontal_base::routing_wait::MAX_ROUTING_WAIT_MS),
            |wait| wait.deadline,
        );
        let provider = consult_route_identity(attempt)
            .map(|(route, _)| route.split('/').next().unwrap_or("").to_string())
            .unwrap_or_default();
        let recorder = prefrontal_base::routing_cooldown::context_recorder(
            &self.ctx.route_cooldown_recorder,
            attempt.registry_context_json.as_deref(),
        );
        let failures = prior.as_ref().map_or(0, |wait| wait.refused_probes);
        let mut wait = match prefrontal_base::routing_wait::RoutingWait::terminal_concurrency_full(
            error, now, deadline, failures,
        ) {
            Some(wait) => wait,
            None => {
                prefrontal_base::routing_wait::terminal_account_wait_with_routing(
                    Some(recorder.as_ref()),
                    &provider,
                    error,
                    now,
                    deadline,
                    i64::from(prior.is_some()),
                )
                .await
            }
        };
        wait.recheck_consult_account(now);
        // Without an account identity or a reset, admission can only retry the same
        // model pool. Give that probe a short budget without timing the model run.
        const UNIDENTIFIED_QUOTA_ADMISSION_WAIT_MS: i64 = 60_000;
        if wait.reason == "account_limit_exhausted"
            && wait.provider_gave_no_reset
            && wait.reading_resets_at_ms.is_none()
            && !["account_ref", "credential_id"].iter().any(|key| {
                error[*key]
                    .as_str()
                    .is_some_and(|account| !account.trim().is_empty())
            })
        {
            wait.deadline = wait
                .deadline
                .min(now.saturating_add(UNIDENTIFIED_QUOTA_ADMISSION_WAIT_MS));
        }
        let exhausted = now >= wait.deadline || wait.retry_at > wait.deadline;
        let evidence = if exhausted {
            wait.expired_json()
        } else {
            wait.error_json()
        };
        // The settled run's record keeps Broca's own error under `provider`, the
        // shape every other consult harvest records. The wait evidence above names
        // the reset but not the account it belongs to, and the route-outcome
        // reporter reads the account and reset from `provider` to fence this model
        // for later selections until the provider's reset.
        let recorded = match serde_json::from_str::<Value>(&evidence) {
            Ok(mut value) if value.is_object() && error.is_object() => {
                value["provider"] = error.clone();
                value.to_string()
            }
            _ => evidence.clone(),
        };
        let id = &attempt.attempt_id;
        let settled = attempt_write_applied(
            id,
            "account-limit error record",
            ports.store().record_attempt_error(id, &recorded, now),
        ) && attempt_write_applied(
            id,
            "account-limit begin_canceling",
            ports.store().begin_canceling(attempt, now),
        ) && attempt_write_applied(
            id,
            "account-limit settle_canceling",
            ports
                .store()
                .settle_canceling(id, ProbeDisposition::ConfirmedTerminal, now),
        );
        if !settled {
            return false;
        }
        if !exhausted {
            match ports.store().get_llm_attempt(id) {
                Ok(Some(mut failed)) => {
                    // Only the replacement attempt needs a new admission. The
                    // settled predecessor keeps its decision and credential evidence;
                    // its send receipt must not bypass admission of the new send.
                    if let Some(mut context) = failed.registry_context_json.as_deref().and_then(|raw| serde_json::from_str::<Value>(raw).ok()) {
                        if let Some(object) = context.as_object_mut() {
                            for key in ["decisionId", "decisionID", "decisionSurface", "project_id", "brocaSend"] {
                                object.remove(key);
                            }
                        }
                        failed.registry_context_json = Some(context.to_string());
                    }
                    match self.create_same_strike_replacement(ports.as_ref(), &consult, &failed, &evidence, now, Some(wait.retry_at)) {
                    Ok(Some(replacement)) => {
                        attempt_write_applied(
                            &replacement.attempt_id,
                            "account-limit replacement routing deferral",
                            ports.store().defer_routing_attempt(&replacement.attempt_id, &recorded, wait.retry_at),
                        );
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: consult attempt {id}: account-limit replacement could not be created: {}",
                        error.message
                    ),
                    }
                }
                Ok(None) => {}
                Err(error) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult attempt {id}: settled account-limit attempt could not be reread for its replacement: {error}"
                ),
            }
        }
        ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
        self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
        true
    }

    pub async fn consult_runtime_drive_due_consult_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) {
        if self.consult_is_paused(ports.as_ref(), &attempt.consult_id) {
            return;
        }
        if self
            .drive_seat_catalog_hold(ports.clone(), attempt, now)
            .await
        {
            return;
        }
        if self
            .drive_due_spec_provider_wall(ports.clone(), attempt, now)
            .await
        {
            return;
        }
        if self.fail_if_unsent_runner_gone(ports.as_ref(), attempt, now) {
            return;
        }
        if attempt.state == LlmAttemptState::Prepared
            && session_release_retry_at(attempt).is_some_and(|retry_at| now < retry_at)
        {
            return;
        }
        if attempt.state == LlmAttemptState::Prepared && consult_send_outcome_unknown(attempt) {
            // A crash after marking delivery uncertain may leave the row prepared. It must
            // enter the status-only path without trying fresh admission or dispatch.
            attempt_write_applied(
                &attempt.attempt_id,
                "follow uncertain delivery",
                ports.store().transition_llm_attempt(
                    &attempt.attempt_id,
                    prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                    now,
                ),
            );
            return;
        }
        let send_wait = prepared_send::saved_runner_receipt(attempt)
            .filter(|receipt| receipt.runner_wait().is_some());
        let live_wait = send_wait
            .is_none()
            .then(|| {
                prefrontal_base::routing_wait::RoutingWait::from_error_json(
                    attempt.error_json.as_deref(),
                )
                .or_else(|| {
                    (attempt.state == LlmAttemptState::Prepared)
                        .then(|| {
                            prefrontal_base::routing_wait::RoutingWait::from_budget_context(
                                attempt.registry_context_json.as_deref(),
                            )
                        })
                        .flatten()
                })
            })
            .flatten();
        if let Some(wait) = &live_wait {
            if now >= wait.deadline {
                attempt_write_applied(
                    &attempt.attempt_id,
                    "fail_llm_attempt_send",
                    ports.store().fail_llm_attempt_send(
                        &attempt.attempt_id,
                        &wait.expired_json(),
                        now,
                    ),
                );
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                return;
            }
            if now < wait.retry_at {
                return;
            }
        }
        if attempt.state == LlmAttemptState::Prepared && live_wait.is_none() {
            // Once a runner has admitted the send, recovery must not run a fresh
            // capability check or require the runner to be reachable again.
            let current = match ports.store().get_llm_attempt_lean(&attempt.attempt_id) {
                Ok(Some(current)) if current.state == LlmAttemptState::Prepared => current,
                _ => return,
            };
            if session_release_retry_at(&current).is_some_and(|retry_at| now < retry_at) {
                return;
            }
            if self.settle_saved_prepared_receipt(ports.as_ref(), &current, now) {
                return;
            }
        }
        let script = self
            .consult_probe_script
            .lock()
            .expect("consult probe script poisoned")
            .clone();
        let consumer = if script.is_some() || attempt.state == LlmAttemptState::Prepared {
            None
        } else {
            match self
                .work
                .llm_runner_consumer_for_placement(&Self::consult_worker_placement(attempt))
                .await
            {
                Ok(consumer) => Some(consumer),
                Err(error) => {
                    let delay = 1_000_i64.saturating_mul(1_i64 << attempt.probe_attempts.min(6));
                    let retry_at = now.saturating_add(delay);
                    if attempt.state == LlmAttemptState::Prepared {
                        log_prepared_attempt_deferred(
                            attempt,
                            retry_at,
                            &format!("no runner connection: {}", error.message),
                        );
                    }
                    attempt_write_applied(
                        &attempt.attempt_id,
                        "reschedule_llm_attempt",
                        ports
                            .store()
                            .reschedule_llm_attempt(&attempt.attempt_id, retry_at, now),
                    );
                    return;
                }
            }
        };
        let consult = ports
            .store()
            .get_consult(&attempt.consult_id)
            .ok()
            .flatten();
        let root = consult_attempt_session_bind(
            attempt,
            &consult
                .as_ref()
                .map(|consult| consult.caller_directory.clone())
                .unwrap_or_else(|| self.ctx.project_root.to_string_lossy().into_owned()),
        );
        // A merge or gather bound to a pinned checkout must not send while that
        // checkout is missing (a restart after cleanup, say): its read tools would
        // find nothing. Re-create it at the same deterministic place before the
        // first send.
        if attempt.state == LlmAttemptState::Prepared
            && script.is_none()
            && (crate::spec::spec_merge_checkout(attempt.registry_context_json.as_deref())
                .is_some()
                || consult_gather_session_root(attempt.registry_context_json.as_deref()).is_some())
            && !root.exists()
        {
            let restored = match consult.as_ref() {
                Some(consult) => self.evidence_read_root(ports.as_ref(), consult).await.ok(),
                None => None,
            };
            if restored.as_ref() != Some(&root) {
                self.defer_blocked_prepared_send(
                    ports.as_ref(),
                    attempt,
                    "pinned_checkout_unavailable",
                    format!(
                        "pinned checkout {} is missing and could not be restored",
                        root.display()
                    ),
                    now,
                );
                return;
            }
        }
        match attempt.state {
            LlmAttemptState::Prepared => {
                if send_wait.is_some()
                    && self
                        .recover_prepared_send_journal(ports.clone(), &root, attempt, attempt, now)
                        .await
                {
                    return;
                }
                let mut scope = if script.is_none() {
                    match self
                        .consult_attempt_scope_ready(ports.as_ref(), &root, attempt)
                        .await
                    {
                        Ok(scope) => scope,
                        Err(error) => {
                            // Only fail on the scope registration timeout if the runner could not have received a send.
                            if repository_session::setup_pending(attempt)
                                && !repository_session::scope_marked(&repository_session::context(
                                    attempt,
                                ))
                                && now
                                    >= review_reseat::first_send_at(attempt)
                                        .saturating_add(REPOSITORY_SCOPE_SETUP_WAIT_MS)
                            {
                                attempt_write_applied(&attempt.attempt_id, "repository session scope unavailable", ports.store().fail_llm_attempt_send(
                                    &attempt.attempt_id, &json!({"code":"send_scope_unavailable", "detail":error.to_string()}).to_string(), now));
                                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                                return;
                            }
                            self.defer_blocked_prepared_send(
                                ports.as_ref(),
                                attempt,
                                "send_scope_unavailable",
                                error.to_string(),
                                now,
                            );
                            return;
                        }
                    }
                } else {
                    None
                };
                let mut attempt_for_send =
                    match ports.store().get_llm_attempt_lean(&attempt.attempt_id) {
                        Ok(Some(current)) if current.state == LlmAttemptState::Prepared => current,
                        _ => return,
                    };
                // Scope registration can await an acknowledgement while a send receipt arrives.
                if session_release_retry_at(&attempt_for_send)
                    .is_some_and(|retry_at| now < retry_at)
                {
                    return;
                }
                if script.is_none()
                    && self
                        .recover_prepared_send_journal(
                            ports.clone(),
                            &root,
                            attempt,
                            &attempt_for_send,
                            now,
                        )
                        .await
                {
                    return;
                }
                let Some(payload) = prepared_consult_body(ports.as_ref(), &attempt_for_send) else {
                    return;
                };
                attempt_for_send.send_payload_json = payload;
                if let Some(consult) = consult.as_ref().filter(|consult| {
                    consult.kind == ConsultKind::Verdict
                        && attempt.phase == ConsultPhase::Fanout
                        && member_slot(&attempt.subject_key).is_some()
                }) {
                    if attempt_for_send.sent_at.is_some() {
                        return;
                    }
                    match self
                        .panelist_send_is_current(ports.as_ref(), consult, &attempt_for_send)
                        .await
                    {
                        Ok(true) => {}
                        Ok(false) => return,
                        Err(error) => {
                            report_unknown_consult_read(
                                "panelist payload",
                                &attempt.consult_id,
                                &error.message,
                            );
                            return;
                        }
                    }
                }
                if script.is_none() {
                    let original_placement = Self::consult_worker_placement(attempt);
                    if let Some(consult) = consult.as_ref() {
                        if !self
                            .admit_frozen_consult_attempt(
                                ports.clone(),
                                consult,
                                &mut attempt_for_send,
                                now,
                            )
                            .await
                        {
                            return;
                        }
                    }
                    if Self::consult_worker_placement(&attempt_for_send) != original_placement {
                        scope = match self
                            .consult_attempt_scope_ready(ports.as_ref(), &root, &attempt_for_send)
                            .await
                        {
                            Ok(scope) => scope,
                            Err(error) => {
                                self.defer_blocked_prepared_send(
                                    ports.as_ref(),
                                    attempt,
                                    "send_scope_unavailable",
                                    error.to_string(),
                                    now,
                                );
                                return;
                            }
                        };
                    }
                    if !self
                        .plan_seat_for_allowed_modules(
                            ports.as_ref(),
                            &root,
                            attempt,
                            &mut attempt_for_send,
                            &mut scope,
                            now,
                        )
                        .await
                    {
                        return;
                    }
                } else if let Some(repaired) = consult.as_ref().and_then(|consult| {
                    repaired_prepared_consult_body(&attempt_for_send, consult.kind)
                }) {
                    attempt_for_send.send_payload_json = repaired;
                }
                let send_payload_json =
                    match self.consult_send_payload_for_dispatch(&attempt_for_send) {
                        Ok(payload) => payload,
                        Err(error) => {
                            let error_json =
                                json!({"code": "invalid_frozen_payload", "detail": error.message})
                                    .to_string();
                            if ports
                                .store()
                                .fail_llm_attempt_send(&attempt.attempt_id, &error_json, now)
                                .is_ok()
                            {
                                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                            }
                            return;
                        }
                    };
                if let Some(script) = script.as_ref() {
                    #[cfg(any(test, feature = "test-support"))]
                    if prefrontal_base::test_mode::active() {
                        record_consult_scripted_send_for_test(&send_payload_json);
                    }
                    // Scripted dispatch: mirror the live send's transition exactly so
                    // the store fence and the sent_at stamp see the same write.
                    if script.send_acknowledged {
                        attempt_write_applied(
                            &attempt.attempt_id,
                            "transition_llm_attempt",
                            ports.store().transition_llm_attempt(
                                &attempt.attempt_id,
                                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                                now,
                            ),
                        );
                    } else {
                        let delay =
                            1_000_i64.saturating_mul(1_i64 << attempt.probe_attempts.min(6));
                        attempt_write_applied(
                            &attempt.attempt_id,
                            "reschedule_llm_attempt",
                            ports.store().reschedule_llm_attempt(
                                &attempt.attempt_id,
                                now.saturating_add(delay),
                                now,
                            ),
                        );
                    }
                    return;
                }
                let placement = Self::consult_worker_placement(&attempt_for_send);
                let requires_submit = serde_json::from_str::<Value>(&send_payload_json)
                    .ok()
                    .is_some_and(|send| {
                        send[prefrontal_base::structured_output::SEND_FIELD]["mode"]
                            == "submit_tool"
                    });
                let needs = if requires_submit {
                    prefrontal_base::llm_runner_consumer::WorkerNeeds::SubmitTool
                } else {
                    prefrontal_base::llm_runner_consumer::WorkerNeeds::FinalText
                };
                let opened = match Box::pin(self.work.open_worker_runner(
                    &placement,
                    &root,
                    &attempt.session_id,
                    needs,
                ))
                .await
                {
                    Ok(consumer) => consumer,
                    Err(error)
                        if error.code == "runner_unavailable"
                            && self.defer_unsent_runner_outage(ports.as_ref(), attempt, now) =>
                    {
                        return
                    }
                    Err(error) if error.code == "runner_unavailable" => {
                        self.defer_blocked_prepared_send(
                            ports.as_ref(),
                            attempt,
                            error.code,
                            error.message,
                            now,
                        );
                        return;
                    }
                    Err(error) if error.code == "runner_capability_missing" => {
                        let detail =
                            json!({"code":error.code,"class":"permanent","detail":error.message})
                                .to_string();
                        attempt_write_applied(
                            &attempt.attempt_id,
                            "worker fit",
                            ports
                                .store()
                                .fail_llm_attempt_send(&attempt.attempt_id, &detail, now),
                        );
                        self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                        return;
                    }
                    Err(_) => {
                        attempt_write_applied(
                            &attempt.attempt_id,
                            "reschedule_llm_attempt",
                            ports.store().reschedule_llm_attempt(
                                &attempt.attempt_id,
                                now.saturating_add(1_000),
                                now,
                            ),
                        );
                        return;
                    }
                };
                let consumer = &opened;
                if repository_session::context(&attempt_for_send)
                    [super::spend_recovery::RESTRICTED_SEAT]
                    == true
                    && !consumer
                        .mode3_feature_advertised(
                            cortexkit_role_llm_runner::capabilities::DECISION_ACCOUNTS_ONLY,
                        )
                        .await
                {
                    self.defer_blocked_prepared_send(
                        ports.as_ref(),
                        attempt,
                        "restricted_decision_runner_unavailable",
                        super::spend_recovery::NO_RUNNER_WITHOUT_EXTRA_COST.to_owned(),
                        now,
                    );
                    return;
                }
                match self
                    .prepare_first_send_scope(
                        ports.as_ref(),
                        &root,
                        consumer,
                        &mut attempt_for_send,
                    )
                    .await
                {
                    Ok(scoping::Decision::Keep) => {}
                    Ok(scoping::Decision::Refresh(ready)) => scope = ready,
                    Ok(scoping::Decision::Retry) => return,
                    Err(error) => {
                        self.defer_blocked_prepared_send(
                            ports.as_ref(),
                            attempt,
                            "send_scope_unavailable",
                            error.to_string(),
                            now,
                        );
                        return;
                    }
                }
                let inline_send_payload = &send_payload_json;
                let planned = if scope.is_some() && repository_session::required(&attempt_for_send)
                {
                    ports
                        .repository_session_payload(
                            &root,
                            consumer,
                            &attempt_for_send,
                            &send_payload_json,
                        )
                        .await
                } else {
                    Ok(send_payload_json.clone())
                };
                let send_payload_json = match planned {
                    Ok(payload) => payload,
                    Err(crate::consult::repository_session_error::RepositorySessionPayloadError::RunnerUnavailable(_)) => {
                        if self.defer_unsent_runner_outage(ports.as_ref(), attempt, now) { return; }
                        attempt_write_applied(&attempt.attempt_id, "reschedule_llm_attempt", ports.store().reschedule_llm_attempt(&attempt.attempt_id, now.saturating_add(5_000), now));
                        return;
                    }
                    Err(crate::consult::repository_session_error::RepositorySessionPayloadError::ModuleNotReady(detail)) => {
                        self.defer_blocked_prepared_send(ports.as_ref(), attempt, "module_not_ready", detail, now);
                        return;
                    }
                    Err(error) => {
                        attempt_write_applied(&attempt.attempt_id, "repository session plan refused", ports.store().fail_llm_attempt_send(
                            &attempt.attempt_id, &json!({"code":"repository_session_plan_unavailable", "detail":format!("Core couldn't build the tool plan for this repository-reading session, so nothing was sent: {error}")}).to_string(), now_ms()));
                        return;
                    }
                };
                // A seat round sent as the next turn of its seat's session must find that
                // session still holding the previous round: a send into a session Broca no
                // longer has would start a new one holding only this round's short turn.
                // The previous round's run is the witness; when Broca has no record of it,
                // the round fails and its retry starts a fresh session with the whole prompt.
                let continued_attempt =
                    serde_json::from_str::<Value>(&attempt_for_send.send_payload_json)
                        .ok()
                        .and_then(|payload| {
                            crate::consult::seat_prompt::continued_attempt_id(&payload)
                                .map(str::to_string)
                        });
                if let Some(continued_attempt) = continued_attempt {
                    let previous = ports
                        .store()
                        .get_llm_attempt_lean(&continued_attempt)
                        .ok()
                        .flatten();
                    let probe = tokio::time::timeout(Duration::from_secs(10), async {
                        let previous = previous.ok_or_else(|| {
                            LlmRunnerConsumerError::Message(
                                "previous seat attempt is unavailable".into(),
                            )
                        })?;
                        self.consult_send_status(
                            ports.as_ref(),
                            &root,
                            Some(consumer),
                            None,
                            &previous,
                        )
                        .await
                    })
                    .await
                    .unwrap_or_else(|_| {
                        Err(
                            prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::Message(
                                "run.status timed out".into(),
                            ),
                        )
                    });
                    let gone = match continued_session_probe(&probe) {
                        ContinuedSessionProbe::Present => false,
                        ContinuedSessionProbe::Gone => true,
                        ContinuedSessionProbe::Unknown => {
                            if probe
                                .as_ref()
                                .is_err_and(LlmRunnerConsumerError::is_daemon_refusal)
                                && self.defer_unsent_runner_outage(ports.as_ref(), attempt, now)
                            {
                                return;
                            }
                            let delay =
                                1_000_i64.saturating_mul(1_i64 << attempt.probe_attempts.min(6));
                            attempt_write_applied(
                                &attempt.attempt_id,
                                "reschedule_llm_attempt",
                                ports.store().reschedule_llm_attempt(
                                    &attempt.attempt_id,
                                    now.saturating_add(delay),
                                    now,
                                ),
                            );
                            return;
                        }
                    };
                    if gone {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] seat_session consult={} round={} subject={} session=fresh rule=previous_session_gone session_id={} continued_attempt={continued_attempt}",
                            attempt.consult_id, attempt.round, attempt.subject_key, attempt.session_id
                        );
                        let error_json = json!({
                            "code": "seat_session_gone",
                            "detail": "The runner holds no record of the seat's previous round, so its session cannot be continued",
                        })
                        .to_string();
                        if ports
                            .store()
                            .fail_llm_attempt_send(&attempt.attempt_id, &error_json, now)
                            .is_ok()
                        {
                            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                        }
                        return;
                    }
                }
                consumer.set_session_initiator(
                    &attempt_for_send.session_id,
                    "consult",
                    consult
                        .as_ref()
                        .and_then(|c| c.caller_session.as_deref())
                        .and_then(|session| {
                            prefrontal_base::entorhinal_sessions::initiating_agent(
                                ports.store().as_ref(),
                                session,
                            )
                        }),
                );
                let send_payload_json = if consult
                    .as_ref()
                    .is_some_and(|consult| consult.kind == ConsultKind::Spec)
                {
                    match Box::pin(self.prepare_picture_delivery(
                        ports.as_ref(),
                        &attempt_for_send,
                        consumer,
                        &root,
                        scope.as_ref(),
                        &send_payload_json,
                        inline_send_payload,
                    ))
                    .await
                    {
                        Ok(Some(picture_send)) => {
                            if picture_send.unscoped {
                                scope = None;
                            }
                            picture_send.payload
                        }
                        Ok(None) => send_payload_json,
                        Err(error) => {
                            self.defer_blocked_prepared_send(
                                ports.as_ref(),
                                attempt,
                                "picture_delivery_unavailable",
                                error.to_string(),
                                now_ms(),
                            );
                            return;
                        }
                    }
                } else {
                    send_payload_json
                };
                let send = tokio::time::timeout(Duration::from_secs(10), async {
                    let current = ports
                        .store()
                        .get_llm_attempt_lean(&attempt_for_send.attempt_id)
                        .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
                    if prepared_send::can_follow(
                        ports.as_ref(),
                        current.as_ref(),
                        &attempt_for_send,
                    )? {
                        self.follow_consult_attempt_with_body(
                            ports.as_ref(),
                            &root,
                            consumer,
                            &attempt_for_send,
                            Some(&attempt_for_send),
                        )
                        .await
                    } else {
                        let sent = consumer
                            .send_frozen_in(
                                &root,
                                &attempt_for_send.session_id,
                                &send_payload_json,
                                scope.as_ref(),
                            )
                            .await;
                        if let Err(error) = &sent {
                            if error.is_daemon_refusal() {
                                store_attempt_outage_refusal(
                                    ports.as_ref(),
                                    &attempt_for_send,
                                    error,
                                )?;
                            }
                        }
                        sent
                    }
                })
                .await;
                self.settle_prepared_consult_delivery(
                    ports,
                    &root,
                    consumer,
                    attempt,
                    &attempt_for_send,
                    send,
                    now,
                )
                .await;
            }
            LlmAttemptState::Sent => {
                // run.status is the liveness authority: it can see an in-flight actor even when
                // the stream has emitted no visible text. Only inspect the transcript after a
                // non-active status, so encrypted reasoning silence cannot look like a stall.
                // While Broca's run events are arriving, the end of this run is learned from
                // its run.ended (or run.paused) event instead of a status read every second.
                // Register before following the send and reading status, so an end that
                // lands between the read and the watch still wakes it.
                let waiter = (script.is_none()
                    && consumer.is_some()
                    && self.ctx.broca_run_events.publisher_live())
                .then(|| {
                    self.ctx.broca_run_events.register(
                        prefrontal_base::bus::broca_run_events::worker_session_ref(
                            &Self::consult_worker_placement(attempt),
                            &root,
                            &attempt.session_id,
                        ),
                    )
                });
                let status = self
                    .consult_send_status(
                        ports.as_ref(),
                        &root,
                        consumer.as_deref(),
                        script.as_ref(),
                        attempt,
                    )
                    .await;
                if matches!(&status, Err(error @ LlmRunnerConsumerError::Module { method, .. })
                    if matches!(method.as_str(), "session.send" | "session.send_status") && error.is_final_send_unknown())
                {
                    return;
                }
                if let Some(wait) = status
                    .as_ref()
                    .ok()
                    .and_then(|status| status.send_wait.as_ref())
                    .or_else(|| {
                        status
                            .is_err()
                            .then(|| send_wait.as_ref().and_then(|reply| reply.runner_wait()))
                            .flatten()
                    })
                {
                    self.settle_runner_send_wait(ports.as_ref(), attempt, wait, now);
                    return;
                }
                if status
                    .as_ref()
                    .is_err_and(|error| self.hold_refused_seat_send(ports.as_ref(), attempt, error))
                {
                    return;
                }
                if let Err(error) = &status {
                    use prefrontal_base::task_lifecycle::runner_wait::{
                        RunnerRecovery, OUTAGE_FAILURE,
                    };
                    let gone = consumer
                        .as_ref()
                        .and_then(|consumer| consumer.recovery_for(error))
                        .or_else(|| error.daemon_recovery())
                        == Some(RunnerRecovery::Gone)
                        || self
                            .work
                            .runner_outage_for(&Self::consult_worker_placement(attempt).module)
                            .is_some_and(|outage| outage.is_gone());
                    if gone || run_status_error_shows_session_gone(error) {
                        let error = if gone {
                            json!({"code":"runner_unavailable","detail":OUTAGE_FAILURE})
                        } else {
                            json!({"code":"runner_session_gone","detail":error.to_string()})
                        };
                        if attempt_write_applied(
                            &attempt.attempt_id,
                            "runner cannot resume the attempt",
                            ports.store().reject_llm_attempt_reply(
                                &attempt.attempt_id,
                                &error.to_string(),
                                None,
                                now,
                            ),
                        ) {
                            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                        }
                        return;
                    }
                }
                let status = status.ok();
                let spend_wait_retry = match (consumer.as_deref(), status.as_ref()) {
                    (Some(consumer), Some(status)) => match Box::pin(self.poll_consult_spend_wait(
                        ports.as_ref(),
                        &root,
                        consumer,
                        attempt,
                        status,
                        now,
                    ))
                    .await
                    {
                        Ok(wait) if wait.stopped => return,
                        Ok(wait) => wait.until,
                        Err(error) => {
                            tracing::warn!(attempt = %attempt.attempt_id, error = %error.message, "could not revisit the seat waiting at its spending limit");
                            None
                        }
                    },
                    _ => None,
                };
                if let Some(wait) = status
                    .as_ref()
                    .and_then(|status| status.error.as_ref())
                    .filter(|error| error["send_outcome"] == "not_delivered")
                    .and_then(prefrontal_base::llm_runner_consumer::SpendingWait::from_run_error)
                {
                    self.settle_consult_spending_wait(ports.as_ref(), attempt, wait, now);
                    return;
                }
                if status.as_ref().is_some_and(|status| {
                    self.handle_member_account_pause(ports.as_ref(), attempt, status, now)
                }) {
                    return;
                }
                let runner_wait = status
                    .as_ref()
                    .is_some_and(|status| status.runner_wait_at(now));
                match status {
                    Some(status)
                        if runner_wait
                            || status.state == Some(LlmRunnerLineageRunState::Active) =>
                    {
                        let watch = waiter.zip(status.run_id.as_deref());
                        let interval = if watch.is_some() {
                            CONSULT_EVENT_BACKSTOP_MS
                        } else if runner_wait {
                            CONSULT_RUNNER_WAIT_POLL_MS
                        } else {
                            1_000
                        };
                        let mut next = now.saturating_add(interval);
                        if let Some(retry) = spend_wait_retry {
                            next = next.min(retry);
                        }
                        if let Some(boundary) = runner_wait
                            .then(|| status.runner_wait_next_check_at(now))
                            .flatten()
                        {
                            next = next.min(boundary);
                        }
                        let refreshed =
                            ports
                                .store()
                                .refresh_llm_attempt(&attempt.attempt_id, next, now);
                        let still_active = matches!(refreshed, Ok(true));
                        attempt_write_applied(
                            &attempt.attempt_id,
                            if runner_wait {
                                "refresh runner wait"
                            } else {
                                "refresh_llm_attempt"
                            },
                            refreshed,
                        );
                        // Install the deadline before the watch can make a buffered end due.
                        if let (true, Some((waiter, run_id))) = (still_active, watch) {
                            waiter.follow_started_run(run_id);
                            self.watch_consult_attempt_run(ports.clone(), attempt, waiter);
                        }
                    }
                    Some(status)
                        if prefrontal_base::llm_runner_consumer::run_state_has_ended(
                            status.state,
                        ) || status.state == Some(LlmRunnerLineageRunState::Unknown) =>
                    {
                        // A non-active status is authoritative enough to harvest the durable
                        // terminal record. If it has no usable reply, enter the cancellation
                        // ladder so its bounded grace probe gets one more read.
                        if !self
                            .harvest_terminal_consult_attempt_with_status(
                                ports.clone(),
                                attempt,
                                &root,
                                consumer.as_deref(),
                                Some(status),
                                now,
                            )
                            .await
                        {
                            attempt_write_applied(
                                &attempt.attempt_id,
                                "begin_canceling",
                                ports.store().begin_canceling(attempt, now),
                            );
                            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                        }
                    }
                    _ => {
                        let delay =
                            1_000_i64.saturating_mul(1_i64 << attempt.probe_attempts.min(6));
                        attempt_write_applied(
                            &attempt.attempt_id,
                            "reschedule_llm_attempt",
                            ports.store().reschedule_llm_attempt(
                                &attempt.attempt_id,
                                now.saturating_add(delay),
                                now,
                            ),
                        );
                    }
                }
            }
            _ => {}
        }
    }

    /// Make a sent attempt due after a run change or when the feed needs reconciliation.
    /// Later probes leave an existing watch in place.
    pub fn watch_consult_attempt_run(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        waiter: prefrontal_base::bus::broca_run_events::RunWaiter,
    ) {
        use prefrontal_base::bus::broca_run_events::WakeReason;

        let Some(claim) = self
            .ctx
            .broca_run_events
            .claim_watch(&format!("consult-attempt:{}", attempt.attempt_id))
        else {
            return;
        };
        let runtime = Arc::new(self.clone());
        let attempt_id = attempt.attempt_id.clone();
        let consult_id = attempt.consult_id.clone();
        tokio::spawn(async move {
            loop {
                let wake = waiter.wait_distinguishing_attached_poll().await;
                if runtime.consult_is_paused(ports.as_ref(), &consult_id) {
                    return;
                }
                if wake != WakeReason::AttachedPoll {
                    break;
                }
                // The durable deadline owns the attached status fallback. This tick
                // only releases watches for attempts settled without a terminal event.
                if matches!(ports.store().is_llm_attempt_sent(&attempt_id), Ok(false)) {
                    return;
                }
            }
            // Let an overlapping status probe install its waiter if it moved
            // the deadline. It may have buffered the same run event.
            drop(waiter);
            drop(claim);
            let now = now_ms();
            // Only a still-sent attempt is rescheduled; a settled or canceling one is left alone.
            if matches!(
                ports.store().refresh_llm_attempt(&attempt_id, now, now),
                Ok(true)
            ) {
                runtime.kick_consult(ports.as_ref(), consult_id);
            }
        });
    }
}

pub const REPOSITORY_SCOPE_SETUP_WAIT_MS: i64 = 30_000;

/// Successors inherit context, but each attempt owns its own one-turn allowance.
pub fn attempt_reply_repair_marker(attempt: &LlmAttemptRecord) -> Option<Value> {
    let context: Value = serde_json::from_str(attempt.registry_context_json.as_deref()?).ok()?;
    let marker = context.get("replyRepair")?;
    (marker["attemptId"] == attempt.attempt_id).then(|| marker.clone())
}

pub fn attempt_runner_continuation_marker(attempt: &LlmAttemptRecord) -> Option<Value> {
    let context: Value = serde_json::from_str(attempt.registry_context_json.as_deref()?).ok()?;
    let marker = context.get("runnerContinuation")?;
    (marker["attemptId"] == attempt.attempt_id).then(|| marker.clone())
}

/// Follow the most recently claimed same-session turn. Older repair, restart or
/// pause markers must never select an earlier run.
pub fn consult_continuation_marker(attempt: &LlmAttemptRecord) -> Option<(&'static str, Value)> {
    consult_active_turn_marker(attempt)
}

pub fn consult_active_turn_marker(attempt: &LlmAttemptRecord) -> Option<(&'static str, Value)> {
    let context = prefrontal_base::routing_cooldown::decode_routing_context(
        attempt.registry_context_json.as_deref(),
    );
    active_turn_in_context(&attempt.attempt_id, &context).map(|(key, value)| (key, value.clone()))
}

pub(super) fn active_turn_in_context<'a>(
    attempt_id: &str,
    context: &'a Value,
) -> Option<(&'static str, &'a Value)> {
    prefrontal_core_store::catalog_hold::active_turn(attempt_id, context)
}

pub enum ReplyRepairKind {
    MissingSubmit,
    InvalidSubmission,
    UnusableText,
}

pub fn required_slice_plan_reply_refusal(
    attempt: &LlmAttemptRecord,
    value: &Value,
) -> Option<ReplyRepairRefusal> {
    // Only decoding failures need a shape repair. Plan-cap and execution checks
    // retain their existing semantic rejection handling.
    match mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
        value,
        &attempt.attempt_id,
        0,
        prefrontal_core::campaign::SpecPlanCaps::default(),
        prefrontal_core::campaign::spec::SpecSlicePlanExecution::Unserialized,
        &[],
    ) {
        MintSlicePlanOutcome::Reask(absent) | MintSlicePlanOutcome::Park(absent) => {
            Some(ReplyRepairRefusal::text(absent.code, absent.detail))
        }
        _ => None,
    }
}

pub struct ReplyRepairRefusal {
    pub kind: ReplyRepairKind,
    pub code: &'static str,
    pub detail: String,
}

impl ReplyRepairRefusal {
    pub fn text(code: &'static str, detail: impl ToString) -> Self {
        Self {
            kind: ReplyRepairKind::UnusableText,
            code,
            detail: detail.to_string(),
        }
    }

    pub fn record(&self) -> Value {
        json!({"code":self.code, "detail":self.detail})
    }

    pub fn prompt(&self) -> String {
        // A decoder may quote the whole reply. Keep the correction useful without
        // sending a second copy of an expensive analysis back to the model.
        let detail = self.detail.chars().take(960).collect::<String>();
        match self.kind {
            ReplyRepairKind::MissingSubmit => "Your turn ended without calling submit_result, so no answer was recorded. Call submit_result now with your answer. Don't repeat your analysis.".into(),
            ReplyRepairKind::InvalidSubmission => format!("submit_result refused your answer: {detail}. Call submit_result again with the corrected answer. Don't repeat your analysis."),
            ReplyRepairKind::UnusableText => format!("Your answer couldn't be used: {detail}. Send it again, corrected, in the reply format your instructions give. Don't repeat your analysis."),
        }
    }
}

/// The route a successor attempt was just selected onto, together with the routing
/// decision that chose it. A successor that replays its predecessor's frozen route
/// selected nothing and passes `None` instead, so no decision is claimed for it.
#[derive(Debug, Clone, Copy)]
pub struct SelectedSuccessorRoute<'a> {
    pub route_key: &'a str,
    pub prompt_params: &'a Value,
    pub capacity_key: Option<&'a str>,
    pub decision_id: &'a str,
    /// The routing surface that made `decision_id`.
    pub decision_surface: prefrontal_base::routing_cooldown::DecisionSurface,
}

/// Whether an attempt sends the gather role's final package reply: the gather
/// phase itself, or the spec targeted gather that runs inside a fanout round.
pub fn consult_attempt_is_gather_like(
    kind: ConsultKind,
    phase: ConsultPhase,
    subject_key: &str,
) -> bool {
    phase == ConsultPhase::Gather
        || crate::spec::is_spec_evidence_regather(kind, phase, subject_key)
}

pub(super) fn repaired_prepared_consult_body(
    attempt: &LlmAttemptRecord,
    kind: ConsultKind,
) -> Option<String> {
    let route_key = frozen_attempt_route_key(attempt)?;
    let mut value = serde_json::from_str::<Value>(&attempt.send_payload_json).ok()?;
    if !repair_frozen_route_dependent_payload(
        &mut value,
        kind,
        attempt.phase,
        &attempt.subject_key,
        &route_key,
    ) {
        return None;
    }
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] consult attempt {}: frozen payload carried cache settings that do not fit route {route_key}; using the route's cache settings",
        attempt.attempt_id
    );
    Some(value.to_string())
}

/// Rebuild the payload members whose valid shape depends on the route: the
/// prompt-cache request (an explicit `ttl` or `role` is first-party Anthropic
/// only, and Broca refuses it at admission on any other provider). Used when an
/// attempt is rerouted, so the successor carries what a first attempt on its new
/// route would carry.
pub fn apply_route_dependent_payload_members(
    payload: &mut Value,
    kind: ConsultKind,
    phase: ConsultPhase,
    subject_key: &str,
    route_key: &str,
) {
    let native_provider = payload["model"]["provider"].as_str();
    match consult_cache_value_for_attempt(kind, phase, subject_key, route_key, native_provider) {
        Some(cache) => payload["cache"] = cache,
        None => {
            if let Some(object) = payload.as_object_mut() {
                object.remove("cache");
            }
        }
    }
}

/// Repair a frozen payload, before it is sent, whose cache request does not fit
/// its own route. Rows rerouted before the successor rebuilt that member carry
/// the predecessor route's cache TTL, which Broca refuses at admission. Only a
/// mismatched `ttl` or `role` is touched: a payload that already fits is left
/// byte-identical, so a retried send keeps its Broca send identity. Returns
/// whether anything changed.
pub fn repair_frozen_route_dependent_payload(
    payload: &mut Value,
    kind: ConsultKind,
    phase: ConsultPhase,
    subject_key: &str,
    route_key: &str,
) -> bool {
    let mut changed = false;
    let native_provider = payload["model"]["provider"].as_str();
    let expected =
        consult_cache_value_for_attempt(kind, phase, subject_key, route_key, native_provider);
    if let Some(frozen) = payload.get("cache").filter(|cache| !cache.is_null()) {
        let member =
            |cache: Option<&Value>, name: &str| cache.and_then(|cache| cache.get(name)).cloned();
        let mismatched = ["ttl", "role"]
            .iter()
            .any(|name| member(Some(frozen), name) != member(expected.as_ref(), name));
        if mismatched {
            match expected {
                Some(cache) => payload["cache"] = cache,
                None => {
                    if let Some(object) = payload.as_object_mut() {
                        object.remove("cache");
                    }
                }
            }
            changed = true;
        }
    }
    changed
}

/// Choose the nearest strictly lower named effort that routing's catalog lists.
pub fn next_lower_reasoning_variant<'a>(current: &str, offered: &'a [String]) -> Option<&'a str> {
    let levels = ["none", "minimal", "low", "medium", "high", "xhigh", "max"];
    let index = levels.iter().position(|level| *level == current)?;
    levels[..index].iter().rev().find_map(|level| {
        offered
            .iter()
            .find(|variant| variant.as_str() == *level)
            .map(String::as_str)
    })
}

/// An exhausted payload must never take the ordinary identical retry arm.
pub fn output_exhaustion_allows_step_down(attempt: &LlmAttemptRecord) -> bool {
    if !crate::consult::panel_seating::output_exhausted(attempt) {
        return true;
    }
    attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|error| error["recovery"]["action"] == "reasoning_step_down")
}

#[derive(Serialize)]
pub struct OutputCeilingExecutionEvent {
    attempt_id: String,
    round: i64,
    subject: String,
    provider_code: &'static str,
    #[serde(flatten)]
    outcome: OutputCeilingOutcome,
}

#[derive(Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum OutputCeilingOutcome {
    ReasoningStepDown {
        successor_attempt_id: String,
        from_variant: Value,
        to_variant: Value,
    },
    Reseat {
        successor_attempt_id: String,
        to_subject: String,
    },
    Died {
        reason: String,
    },
}

/// Report executed recovery from durable attempt links, not a planned retry that
/// may never have been inserted. The provider's original error remains on its row.
pub fn output_ceiling_execution_events(
    attempts: &[LlmAttemptRecord],
) -> Vec<OutputCeilingExecutionEvent> {
    let mut exhausted = attempts
        .iter()
        .filter(|attempt| {
            attempt.phase == ConsultPhase::Fanout
                && crate::consult::panel_seating::typed_output_ceiling(attempt)
        })
        .collect::<Vec<_>>();
    exhausted.sort_by_key(|attempt| {
        (
            attempt.round,
            member_slot(&attempt.subject_key),
            attempt.created_at,
            attempt.attempt_n,
        )
    });
    exhausted
        .into_iter()
        .filter_map(|attempt| {
            let successor = attempts.iter().find(|next| {
                next.phase == ConsultPhase::Fanout
                    && next.round == attempt.round
                    && next.subject_key == attempt.subject_key
                    && next.attempt_n == attempt.attempt_n + 1
            });
            let replacement = attempts.iter().find(|next| {
                next.phase == ConsultPhase::Fanout
                    && next.round == attempt.round
                    && next
                        .registry_context_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                        .is_some_and(|meta| {
                            meta["outputExhaustionRecovery"]["from_attempt_id"]
                                == attempt.attempt_id
                        })
            });
            let outcome = if let Some(next) = successor {
                let context: Value =
                    serde_json::from_str(next.registry_context_json.as_deref()?).ok()?;
                OutputCeilingOutcome::ReasoningStepDown {
                    successor_attempt_id: next.attempt_id.clone(),
                    from_variant: context["outputExhaustionRecovery"]["from_variant"].clone(),
                    to_variant: context["outputExhaustionRecovery"]["to_variant"].clone(),
                }
            } else if let Some(next) = replacement {
                OutputCeilingOutcome::Reseat {
                    successor_attempt_id: next.attempt_id.clone(),
                    to_subject: next.subject_key.clone(),
                }
            } else if matches!(
                attempt.state,
                LlmAttemptState::Failed | LlmAttemptState::Dead | LlmAttemptState::Canceled
            ) {
                OutputCeilingOutcome::Died {
                    reason: "no_eligible_phase_spare".to_owned(),
                }
            } else {
                return None;
            };
            Some(OutputCeilingExecutionEvent {
                attempt_id: attempt.attempt_id.clone(),
                round: attempt.round,
                subject: attempt.subject_key.clone(),
                provider_code: "output_ceiling",
                outcome,
            })
        })
        .collect()
}

/// How the cancel-grace log names a permanent attempt error. A provider's
/// refusal of the request and this module's decoder refusing the reply are both
/// recorded with class `permanent`, but they point at different places: calling a
/// reply the decoder could not read a "provider refusal" sent the reader to the
/// provider. Returns `None` when the error is not permanent.
pub fn permanent_attempt_error_label(error_json: Option<&str>) -> Option<String> {
    let value = error_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok())?;
    if let Some(provider) = value.get("provider") {
        if provider.get("class").and_then(Value::as_str) == Some("permanent") {
            return Some("permanent provider refusal".to_string());
        }
    }
    if value.get("class").and_then(Value::as_str) != Some("permanent") {
        return None;
    }
    let code = value
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let message = value
        .get("message")
        .or_else(|| value.get("detail"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .chars()
        .take(300)
        .collect::<String>();
    let what = if MODEL_OUTPUT_REFUSAL_CODES.contains(&code) {
        "the run finished but its reply was undecodable"
    } else {
        "the module refused the attempt"
    };
    Some(format!("{what} ({code}: {message})"))
}

/// [`permanent_attempt_error_label`] for a log line. A decoder's message about a model's
/// reply quotes the reply, so only its code is named.
fn permanent_attempt_error_log_label(error_json: Option<&str>) -> String {
    let code = error_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|error| error["code"].as_str().map(str::to_owned))
        .filter(|code| MODEL_OUTPUT_REFUSAL_CODES.contains(&code.as_str()));
    match code {
        Some(code) => format!("the run finished but its reply was undecodable ({code})"),
        None => permanent_attempt_error_label(error_json)
            .unwrap_or_else(|| "permanent refusal".to_string()),
    }
}

/// Outcome of harvesting a classify reply: settled (accepted or retryable-failed).
pub enum ClassifyHarvest {
    Settled(bool),
}

/// Stop only the submission and run this attempt's send started. A continued
/// session can already be running a different round, which this must not cancel.
pub async fn cancel_consult_attempt_run(
    consumer: &LlmRunnerConsumer,
    store: &AlfonsoCoreStore,
    root: &Path,
    attempt: &LlmAttemptRecord,
) -> Result<(), LlmRunnerConsumerError> {
    use crate::consult::send_stop::{unresolved, ConsultSendStop};
    use prefrontal_base::llm_runner_consumer::SendStopTarget;
    let stop = ConsultSendStop {
        consumer,
        store,
        root,
        attempt,
        read_as: "send_abort",
    };
    if stop.current()?.is_none() {
        return Err(unresolved());
    }
    let run_id = match stop.stop_queue().await? {
        SendStopTarget::Started(run) => run,
        SendStopTarget::Finished(_)
        | SendStopTarget::DeliveredWithoutRun
        | SendStopTarget::Settled => return Ok(()),
        SendStopTarget::Pending(_) => unreachable!("stop_queue does not return pending"),
    };
    if stop.current()?.is_none() {
        return Err(unresolved());
    }
    // Keep the run checkpoint for the grace probe: cancellation must not erase
    // the identity of a run that could have completed just before it stopped.
    let scope = stop.scope(attempt)?;
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        consumer.cancel_in(root, &attempt.session_id, &run_id, scope.as_ref()),
    )
    .await
    .map_err(|_| unresolved())??;
    if outcome.is_miss() {
        return Err(unresolved());
    }
    stop.checkpoint(&SendStopTarget::Finished(run_id))
}

pub fn next_replacement_attempt_id(predecessor: &str) -> String {
    let (base, ordinal) = replacement_attempt_identity(predecessor);
    format!("{base}-grace-replacement-{}", ordinal.saturating_add(1))
}

pub fn replacement_attempt_identity(predecessor: &str) -> (&str, u64) {
    // Count older repeated suffixes or read the numeric replacement ordinal.
    // Reuse the original prefix so each replacement's session ID stays bounded.
    let (base, tail) = predecessor
        .split_once("-grace-replacement")
        .unwrap_or((predecessor, ""));
    let ordinal = tail
        .strip_prefix('-')
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or_else(|| {
            if base == predecessor {
                0
            } else {
                1 + tail.matches("-grace-replacement").count() as u64
            }
        });
    (base, ordinal)
}

fn session_release_retry_at(attempt: &LlmAttemptRecord) -> Option<i64> {
    let context: Value = serde_json::from_str(attempt.registry_context_json.as_deref()?).ok()?;
    let retry = context.get("sessionReleaseRetry")?;
    (retry["send_id"].as_str() == Some(attempt.send_id.as_str()))
        .then(|| retry["at_ms"].as_i64())
        .flatten()
}

pub fn consult_send_outcome_unknown(attempt: &LlmAttemptRecord) -> bool {
    attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|error| error["send_outcome"] == "unknown")
}

pub(crate) fn consult_send_is_final_unknown(attempt: &LlmAttemptRecord) -> bool {
    attempt.state == LlmAttemptState::Dead
        && attempt
            .error_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .is_some_and(|error| {
                error["runner_code"] == prefrontal_base::llm_runner_consumer::SEND_OUTCOME_UNKNOWN
            })
}

#[cfg(any(test, feature = "test-support"))]
pub struct ConsultScriptedSendTripwire;

#[cfg(any(test, feature = "test-support"))]
impl Drop for ConsultScriptedSendTripwire {
    fn drop(&mut self) {
        CONSULT_SCRIPTED_SEND_TRIPWIRE.with(|tripwire| tripwire.set(false));
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn consult_scripted_send_tripwire_for_test() -> ConsultScriptedSendTripwire {
    CONSULT_SCRIPTED_SEND_TRIPWIRE.with(|tripwire| tripwire.set(true));
    ConsultScriptedSendTripwire
}

#[cfg(any(test, feature = "test-support"))]
pub fn record_consult_scripted_send_for_test(payload: &str) {
    CONSULT_SCRIPTED_SEND_TRIPWIRE.with(|tripwire| {
        assert!(
            !tripwire.get(),
            "tripwire runner: a mechanical ruling application called the model"
        )
    });
    CONSULT_SCRIPTED_SENDS.with(|sends| {
        if let Some(sends) = sends.borrow_mut().as_mut() {
            sends.push(payload.to_owned());
        }
    });
}

#[cfg(any(test, feature = "test-support"))]
pub fn capture_consult_scripted_sends_for_test() {
    CONSULT_SCRIPTED_SENDS.with(|sends| *sends.borrow_mut() = Some(Vec::new()));
}

#[cfg(any(test, feature = "test-support"))]
pub fn take_consult_scripted_sends_for_test() -> Vec<String> {
    CONSULT_SCRIPTED_SENDS.with(|sends| sends.borrow_mut().take().unwrap_or_default())
}

pub fn consult_generation_config(prompt_params: &Value) -> Value {
    let mut generation = json!({});
    for (source, target) in [
        ("top_p", "top_p"),
        ("topP", "top_p"),
        ("stop_sequences", "stop_sequences"),
        ("stopSequences", "stop_sequences"),
    ] {
        if let Some(value) = prompt_params.get(source).filter(|value| !value.is_null()) {
            generation[target] = value.clone();
        }
    }
    generation
}

// Use explicit token enumeration instead of prose descriptions. Prose allowed
// models to guess vocabulary, causing invalid responses to silently default to
// conservative values.
//
// Each class must be decidable from its own line. The campaign definition used to
// live only under `route`, with the class line cross-referencing it ("for
// route=campaign use EVALUATE"), so a model had to decide route first and then
// apply a mapping to get class right. Models that only read the prompt then almost
// never chose EVALUATE for a campaign, so the campaign clause is quoted into the
// class description itself. A trained classifier can learn such a mapping, but a
// retrain on another base or a prompt-only fallback would silently lose it.
//
// The same rule applies to every class, not only EVALUATE. The vocabulary used to
// name AUDIT, DIAGNOSE, EXPLAIN and PLAN without defining them, so a reading model
// fell back to the one class it had a definition for: a broad design brainstorm
// came back EVALUATE and was served the 24k evaluate evidence package instead of
// the 40k design-review one. The class token is DESIGN_REVIEW, the canonical name
// every downstream reader (package budget, panel size, iq floor, partition
// splitter) keys on; PLAN is no longer offered. The validator still accepts PLAN
// because a classifier trained on the earlier prompt can keep emitting it, and
// the alias table still resolves it for plans already stored with that token.
//
// Athena no longer runs experiments, so `route` is always "verdict". The
// measurable-experiment wording stays in EVALUATE's definition because such
// requests still arrive and are evaluations.
pub const CLASSIFY_CONSULT_SYSTEM_PROMPT_V3: &str = "Classify a request for a consultation engine. Return ONE JSON object only: no markdown, no commentary. Every field is required and every value must come from the exact vocabulary below.\n\
- schema: the integer 1\n\
- route: the string \"verdict\"\n\
- class: one of \"AUDIT\" | \"DESIGN_REVIEW\" | \"DIAGNOSE\" | \"EVALUATE\" | \"EXPLAIN\". Pick the one whose definition matches what the request asks for:\n\
  * \"AUDIT\": find defects, bugs or risks in existing code or in a specific change\n\
  * \"DESIGN_REVIEW\": review, shape or brainstorm a design, architecture or approach before or during implementation, including open-ended design exploration with no fixed set of options\n\
  * \"DIAGNOSE\": explain the cause of an observed failure, error or unexpected behavior\n\
  * \"EVALUATE\": compare or measure concrete options against each other, AND any supervised measurable experiment or optimization campaign: an explicit objective metric measured by a harness on a machine, with a time or round budget\n\
  * \"EXPLAIN\": describe how existing code or a system works, with no defect to find, cause to diagnose or choice to make\n\
- evidence_mode: one of \"shared\" | \"hybrid\" | \"independent\"\n\
- execution_mode: one of \"vocabulary-restricted\" | \"full-session\"\n\
- panel_spec: an object with size (integer 1-8), iq_floor (integer 0-100), diversity (the string \"family\"), class (repeat the top-level class)\n\
- gather: boolean: true when repository evidence should be collected first\n\
Example (verdict): {\"schema\":1,\"route\":\"verdict\",\"class\":\"EVALUATE\",\"evidence_mode\":\"shared\",\"execution_mode\":\"vocabulary-restricted\",\"panel_spec\":{\"size\":3,\"iq_floor\":80,\"diversity\":\"family\",\"class\":\"EVALUATE\"},\"gather\":true}\n\
Example (verdict): {\"schema\":1,\"route\":\"verdict\",\"class\":\"AUDIT\",\"evidence_mode\":\"shared\",\"execution_mode\":\"vocabulary-restricted\",\"panel_spec\":{\"size\":3,\"iq_floor\":70,\"diversity\":\"family\",\"class\":\"AUDIT\"},\"gather\":true}";

/// How long a sent attempt whose run is followed by Broca's run events waits before
/// its next `run.status` probe. The event of the run ending normally comes first;
/// this probe covers an event that never arrives.
pub const CONSULT_EVENT_BACKSTOP_MS: i64 = 120_000;

// Poll long waits once a minute when events cannot wake the seat. A reported
// resume or deadline can still make the next check due sooner.
const CONSULT_RUNNER_WAIT_POLL_MS: i64 = 60_000;

pub const CONSULT_DRIVE_ITERATION_CAP: usize = 32;

pub const PARTITION_CHILD_SKIP_CYCLE_CAP: u32 = 10;

/// The subject part of an attempt id, and the fingerprint that tells subjects with the
/// same part apart. The id stands in log lines, session ids and send ids, and the subject
/// of a search holds the query a model wrote, so a search shows only its lane. Its
/// fingerprint is longer, because it alone separates two searches of one lane.
fn attempt_id_subject(subject_key: &str) -> (String, String) {
    if let Some(search) = subject_key.strip_prefix("search:") {
        let lane = search
            .split(':')
            .next()
            .unwrap_or_default()
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .take(16)
            .collect::<String>();
        let hash = blake3::hash(subject_key.as_bytes());
        return (
            format!("search-{lane}"),
            format!("-{}", &hash.to_hex().as_str()[..16]),
        );
    }
    let subject = subject_key
        .chars()
        .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '-' })
        .collect();
    (subject, subject_fingerprint_suffix(subject_key))
}

pub fn consult_attempt_id(
    consult_id: &str,
    phase: ConsultPhase,
    round: i64,
    subject_key: &str,
    attempt_n: i64,
) -> String {
    let (subject, fingerprint) = attempt_id_subject(subject_key);
    match phase {
        // Discuss is per-seat per-round like fanout: a subject-less form would
        // make every panel seat collide on one attempt id, so only the first seat
        // could get an attempt and the round could never complete.
        ConsultPhase::Fanout | ConsultPhase::Merge | ConsultPhase::Discuss => {
            format!(
                "{consult_id}-{}-r{round}-{subject}{fingerprint}-a{attempt_n}",
                phase.token()
            )
        }
        ConsultPhase::Plan => format!("{consult_id}-plan-{subject}{fingerprint}-a{attempt_n}"),
        _ => format!("{consult_id}-{}-a{attempt_n}", phase.token()),
    }
}

/// The prompt-cache value for one attempt. The key follows the role material the
/// attempt sends, which the phase names for every attempt except two spec legs that
/// run in fanout: the ruling application pass sends the aggregator's material, so it
/// takes the aggregator's key, and the targeted gather sends the gather material, so
/// it takes the gather key.
pub fn consult_cache_value_for_attempt(
    kind: ConsultKind,
    phase: ConsultPhase,
    subject_key: &str,
    route_key: &str,
    native_provider: Option<&str>,
) -> Option<Value> {
    let phase = if kind == ConsultKind::Spec && subject_key == SPEC_RULING_APPLICATION_SUBJECT {
        ConsultPhase::Merge
    } else if crate::spec::is_spec_evidence_regather(kind, phase, subject_key) {
        // The targeted gather sends the gather role's material.
        ConsultPhase::Gather
    } else {
        phase
    };
    get_consult_cache_value_for_kind(kind, phase, route_key, native_provider)
}

/// A phase can host both a recurring seat and a one-shot gather. Classify the
/// role actually sent, rather than enabling warming for every fanout or merge.
pub fn consult_send_purpose(
    kind: ConsultKind,
    phase: ConsultPhase,
    subject_key: &str,
) -> &'static str {
    if consult_attempt_is_gather_like(kind, phase, subject_key)
        || (phase == ConsultPhase::Merge && kind != ConsultKind::Spec)
    {
        return "sidekick.gather";
    }
    if kind == ConsultKind::Spec && subject_key == SPEC_MINT_ONLY_AGGREGATOR_SUBJECT {
        return "reviewer";
    }
    if kind == ConsultKind::Spec && subject_key == SPEC_RULING_APPLICATION_SUBJECT {
        return "spec.merge";
    }
    match (kind, phase) {
        (_, ConsultPhase::Classify) => "athena.classify",
        (_, ConsultPhase::Synthesize) => "athena.synthesizer",
        (ConsultKind::Verdict, ConsultPhase::Fanout) => "athena.panel_member",
        (ConsultKind::Spec, ConsultPhase::Fanout) => "spec.reviewer",
        (ConsultKind::Spec, ConsultPhase::Discuss) => "spec.discuss",
        (ConsultKind::Spec, ConsultPhase::Merge) => "spec.merge",
        _ => "",
    }
}

/// Build a title from explicit human-facing metadata and the seat's fixed role. The prompt is
/// intentionally not a fallback: consult prompts may contain whole briefs or sensitive text.
pub fn consult_send_title(
    kind: ConsultKind,
    prompt_json: &str,
    phase: ConsultPhase,
    subject_key: &str,
) -> String {
    let prompt = serde_json::from_str::<Value>(prompt_json).unwrap_or(Value::Null);
    let named_title = ["title", "draftTitle"]
        .into_iter()
        .find_map(|field| prompt.get(field).and_then(Value::as_str))
        .map(str::trim)
        .filter(|title| !title.is_empty());
    let fallback = match kind {
        ConsultKind::Verdict => "Athena consult",
        ConsultKind::Spec => "Spec campaign",
    };
    let role = match consult_send_purpose(kind, phase, subject_key) {
        "athena.classify" => "classifier",
        "athena.synthesizer" => "synthesizer",
        "athena.panel_member" | "reviewer" | "spec.reviewer" => "reviewer",
        "spec.discuss" => "discussant",
        "spec.merge" => "merger",
        "sidekick.gather" => "gatherer",
        _ => "seat",
    };
    format!("{} — {role}", named_title.unwrap_or(fallback))
}

/// Aggregators that read repository content reuse the same prompt prefix within
/// a run and across rounds, so use the cache settings for aggregators without tools.
pub fn spec_merge_tool_loop_cache_value(route_key: &str, native_provider: Option<&str>) -> Value {
    get_consult_cache_value_for_kind(
        ConsultKind::Spec,
        ConsultPhase::Merge,
        route_key,
        native_provider,
    )
    .expect("merge has cache parameters")
}

fn is_first_party_anthropic(native_provider: Option<&str>) -> bool {
    native_provider.is_some_and(prefrontal_base::llm_runner_consumer::is_first_party_anthropic)
}

/// Single-invocation phases disable cache writes; recurring seats keep the same
/// TTL on every round. Explicit TTLs are supported only by first-party Anthropic.
pub fn get_consult_cache_value_for_kind(
    kind: ConsultKind,
    phase: ConsultPhase,
    route_key: &str,
    native_provider: Option<&str>,
) -> Option<Value> {
    if matches!(
        phase,
        ConsultPhase::Classify | ConsultPhase::Plan | ConsultPhase::Synthesize
    ) {
        return Some(json!({"mode": "none"}));
    }
    if phase == ConsultPhase::Discuss {
        return is_first_party_anthropic(native_provider).then(|| json!({"ttl": "1h"}));
    }
    let key = match phase {
        ConsultPhase::Gather => {
            prefrontal_base::persona::role::cache_identity::current_gather_campaign_cache_key()
        }
        ConsultPhase::Merge if kind == ConsultKind::Spec => {
            prefrontal_base::persona::role::cache_identity::current_aggregator_campaign_cache_key()
        }
        ConsultPhase::Merge => {
            prefrontal_base::persona::role::cache_identity::current_gather_campaign_cache_key()
        }
        ConsultPhase::Fanout => MEMBER_CONSULT_CACHE_KEY_V3.to_string(),
        _ => return None,
    };
    if phase == ConsultPhase::Gather {
        return Some(if is_first_party_anthropic(native_provider) {
            anthropic_multi_send_cache_value(&key)
        } else {
            json!({"key": key})
        });
    }
    let had_key = (kind == ConsultKind::Spec && phase == ConsultPhase::Merge)
        || !prefrontal_base::llm_runner_consumer::is_anthropic_family(route_key);
    let mut cache = if had_key {
        json!({"key": key})
    } else {
        json!({})
    };
    if is_first_party_anthropic(native_provider) {
        cache["ttl"] = json!("1h");
    }
    (!cache.as_object().unwrap().is_empty()).then_some(cache)
}

/// One line for every send of a prepared consult attempt that is put off, naming why. A
/// prepared attempt that kept failing to send used to retry silently until its deadline,
/// and its replacement after it, with nothing in the log to say what held it.
pub fn log_prepared_attempt_deferred(attempt: &LlmAttemptRecord, retry_at: i64, reason: &str) {
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] WARN: prepared consult attempt {} not sent (try {}), retrying at {retry_at}: {reason}",
        attempt.attempt_id,
        attempt.probe_attempts + 1,
    );
}

/// Whether a drive step left an attempt's row as it found it: same state and every
/// field a drive write moves (next action, probe count, cancel stamps, recorded error,
/// send and settle stamps). Only these fields are compared because the row the loop
/// drove came from a snapshot that may leave others, such as the frozen payload, unread.
pub fn attempt_drive_left_row_unchanged(
    before: &LlmAttemptRecord,
    after: &LlmAttemptRecord,
) -> bool {
    before.state == after.state
        && before.next_action_at == after.next_action_at
        && before.probe_attempts == after.probe_attempts
        && before.cancel_requested_at == after.cancel_requested_at
        && before.cancel_grace_at == after.cancel_grace_at
        && before.error_json == after.error_json
        && before.sent_at == after.sent_at
        && before.settled_at == after.settled_at
}

/// Log a consult attempt write that failed and report whether it applied. The drive
/// steps used to discard these results; the drive loop now checks the row itself
/// (`consult_attempt_drive_moved`), and this keeps each failed write in the log.
pub fn attempt_write_applied<T, E: std::fmt::Display>(
    attempt_id: &str,
    write: &str,
    result: Result<T, E>,
) -> bool {
    match result {
        Ok(_) => true,
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: consult attempt {attempt_id}: {write} write failed: {error}"
            );
            #[cfg(any(test, feature = "test-support"))]
            if prefrontal_base::test_mode::active() {
                FAILED_ATTEMPT_WRITES.with(|failed| {
                    failed
                        .borrow_mut()
                        .push((attempt_id.to_owned(), write.to_owned()));
                });
            }
            false
        }
    }
}

/// Take the attempt write failures reported on this thread since the last call.
#[cfg(any(test, feature = "test-support"))]
pub fn take_failed_attempt_writes_for_test() -> Vec<(String, String)> {
    FAILED_ATTEMPT_WRITES.with(|failed| std::mem::take(&mut *failed.borrow_mut()))
}

/// What a `run.status` probe of a seat's previous round says about continuing its session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContinuedSessionProbe {
    /// Broca still has the previous round's run, so the next round continues the session.
    Present,
    /// Broca has no such run, or permanently refuses to open the session's history: the
    /// round fails so its retry starts a fresh session holding the whole prompt.
    Gone,
    /// The probe failed in a way that may clear; the send waits and probes again.
    Unknown,
}

/// Whether a failed `run.status` probe proves the session it asked about is gone for good.
/// Only typed refusals count: `expired`, `history_unreachable`, or `open_failed`.
/// Every other error, including a transport failure whose text
/// happens to contain `404` and a code such as `unknown_run` that Broca does not send for
/// `run.status` (it answers an unknown run with the `unknown` state instead), may clear.
pub fn run_status_error_shows_session_gone(
    error: &prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError,
) -> bool {
    matches!(error, LlmRunnerConsumerError::Module { code, .. }
        if code == cortexkit_role_llm_runner::errors::EXPIRED)
        || prefrontal_base::llm_runner_consumer::session_read_refusal(error).is_some()
}

/// Classify the `run.status` probe a continued seat round makes before its send.
pub fn continued_session_probe(
    probe: &Result<
        LlmRunnerStatusSnapshot,
        prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError,
    >,
) -> ContinuedSessionProbe {
    match probe {
        Ok(status) if status.state == Some(LlmRunnerLineageRunState::Unknown) => {
            ContinuedSessionProbe::Gone
        }
        Ok(_) => ContinuedSessionProbe::Present,
        Err(error) if run_status_error_shows_session_gone(error) => ContinuedSessionProbe::Gone,
        Err(_) => ContinuedSessionProbe::Unknown,
    }
}

/// Classify the `run.status` probe of a canceling attempt's own run once its cancel grace
/// has run out. A known ended state, `unknown` included, counts as terminal, so its
/// replay is bounded by the terminal-expiry allowance. A paused or unrecognized state
/// does not prove termination. A session Broca
/// refuses for good (the same typed refusals a continued round treats as gone) is a
/// missing run; any other probe failure leaves the run unqueryable.
pub fn cancel_grace_probe_disposition(
    status: &Result<
        LlmRunnerStatusSnapshot,
        prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError,
    >,
    now: i64,
) -> ProbeDisposition {
    match status {
        Ok(status)
            if status.runner_wait_at(now)
                || matches!(
                    status.state,
                    Some(LlmRunnerLineageRunState::Paused | LlmRunnerLineageRunState::Unrecognized)
                ) =>
        {
            ProbeDisposition::Unknown
        }
        Ok(status)
            if status.state == Some(LlmRunnerLineageRunState::Active)
                && !status.error.as_ref().is_some_and(|error| !error.is_null()) =>
        {
            ProbeDisposition::Active
        }
        Ok(status) if status.state.is_some() => ProbeDisposition::ConfirmedTerminal,
        Err(error) if run_status_error_shows_session_gone(error) => ProbeDisposition::NoMatchingRun,
        _ => ProbeDisposition::Unknown,
    }
}

/// Gather reuses its prefix over a short tool loop rather than panel rounds.
pub fn anthropic_multi_send_cache_value(key: &str) -> Value {
    json!({ "key": key, "role": "primary", "ttl": "5m" })
}

#[cfg(test)]
mod log_content_tests {
    use super::*;

    #[test]
    fn a_search_attempt_id_never_spells_out_the_query() {
        let id = |query: &str| {
            consult_attempt_id(
                "ct_1",
                ConsultPhase::Merge,
                2,
                &format!("search:lexical:{query}"),
                1,
            )
        };
        let first = id("marker words");
        assert!(
            first.starts_with("ct_1-merge-r2-search-lexical-"),
            "{first}"
        );
        assert!(!first.contains("marker"), "{first}");
        assert_eq!(first, id("marker words"));
        assert_ne!(first, id("marker-words"));
        assert!(id(&"marker ".repeat(200)).len() < 80);
        assert!(
            consult_attempt_id("ct_1", ConsultPhase::Merge, 2, "read:/a/b.rs:1-2", 1)
                .starts_with("ct_1-merge-r2-read--a-b-rs-1-2-")
        );
    }

    #[test]
    fn the_cancel_grace_label_of_an_undecodable_reply_names_only_its_code() {
        let reply = json!({
            "code": "member_reply_unparseable",
            "class": "permanent",
            "message": "unknown field `marker words`",
        })
        .to_string();
        let label = permanent_attempt_error_log_label(Some(&reply));
        assert!(label.contains("member_reply_unparseable"), "{label}");
        assert!(!label.contains("marker"), "{label}");

        let refusal = json!({
            "code": "scope_owner_mismatch",
            "class": "permanent",
            "message": "owner=another-module",
        })
        .to_string();
        let label = permanent_attempt_error_log_label(Some(&refusal));
        assert!(label.contains("owner=another-module"), "{label}");
    }
}
