//! Spec rounds.

use super::*;
use crate::consult::runtime::review_reseat::PreStartSeatRefusal;
use crate::consult::runtime::{
    account_seat_budget_spent, finish_reseat, panel_model_wait_error, selection_wait_error,
    SeatPreparation,
};
use prefrontal_core_store::inbox::CoreNoticeOutcome;
use prefrontal_core_store::PartialMemberVerdictOutcome;

impl CampaignService {
    pub fn spec_round_seat_honesty_context(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Option<SpecRoundSeatHonesty>, ManagerOpError> {
        let panel_rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let lineage_prior_seated = if snapshot
            .panel_round
            .as_ref()
            .is_some_and(|panel| panel.round == 0)
        {
            ports
                .store()
                .get_campaign(&snapshot.consult.consult_id)
                .map_err(ManagerOpError::store)?
                .and_then(|campaign| campaign.refired_from)
                .map(|source_id| {
                    ports
                        .store()
                        .list_panel_rounds(&source_id)
                        .map_err(ManagerOpError::store)
                        .map(|rounds| {
                            rounds
                                .into_iter()
                                .max_by_key(|panel| panel.round)
                                .and_then(|panel| {
                                    serde_json::from_str::<Vec<Option<Value>>>(&panel.panel_json)
                                        .ok()
                                })
                                .map(|slots| slots.iter().flatten().count())
                        })
                })
                .transpose()?
                .flatten()
        } else {
            None
        };
        Ok(spec_round_seat_honesty(
            snapshot,
            &panel_rounds,
            lineage_prior_seated,
        ))
    }

    /// Keep the account-reset retry intact while scheduling a single owner
    /// notice after two hours. The hold's start time keeps crash replays and
    /// rechecks of one hold on one key without silencing a later, separate hold.
    /// The hold counts as notified only once the inbox has the notice.
    pub fn spec_pinned_account_wait_next_action(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        wait: &mut prefrontal_base::routing_wait::RoutingWait,
        now: i64,
    ) -> Result<i64, ManagerOpError> {
        if !wait.is_pinned_account_wait() {
            return Ok(wait.retry_at);
        }
        let Some(hold) = &mut wait.pinned_route else {
            return Ok(wait.retry_at);
        };
        if hold.owner_notified {
            return Ok(wait.retry_at);
        }
        if hold.started_at_ms == 0 {
            hold.started_at_ms = now;
        }
        let notice_at = hold
            .started_at_ms
            .saturating_add(prefrontal_base::routing_wait::PINNED_ACCOUNT_NOTICE_MS);
        if now < notice_at {
            return Ok(wait.retry_at.min(notice_at));
        }

        let id = &consult.consult_id;
        let effect_id = format!(
            "notify-spec-pinned-account-wait-{id}-{}",
            hold.started_at_ms
        );
        // The notice text names the next retry time, which moves between
        // passes. A notice filed just before a crash would make a refiled one
        // an idempotency conflict, so an existing notice counts as sent.
        if !ports
            .store()
            .inbox_group_f_notice_exists("spec_caller_notice", &effect_id)
            .map_err(ManagerOpError::store)?
        {
            let hold = wait.pinned_route.as_ref().expect("pinned account wait");
            let next = chrono::DateTime::from_timestamp_millis(wait.retry_at)
                .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                .unwrap_or_else(|| wait.retry_at.to_string());
            let text = format!("Spec campaign {id} has waited over two hours for its pinned model {} ({}). Prefrontal asks routing again at {next} and every 15 minutes after that, and the campaign resumes by itself once the model is admitted. No fallback model is used; earlier findings and folds are intact.", hold.route, wait.reason);
            let payload = campaign_notify_payload(
                ports.store(),
                consult,
                id,
                "waiting_for_account",
                "not_created",
                None,
                None,
                &text,
            )?;
            let snapshot = ports
                .store()
                .get_consult_snapshot(id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError::corrupt("account wait consult is missing"))?;
            match self.record_spec_dispatch_caller_wake(ports, &snapshot, effect_id, payload)? {
                None | Some(CoreNoticeOutcome::Inserted { .. }) => {}
                // The notice reached no head, or the inbox refused it. Leave the
                // hold unacknowledged and try again at the next admission check.
                Some(CoreNoticeOutcome::Refused { code }) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: account wait notice for {id} was refused ({code}); trying again at the next admission check");
                    return Ok(wait.retry_at);
                }
                Some(CoreNoticeOutcome::Unresolved { reason }) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: account wait notice for {id} has no head to reach ({reason}); trying again at the next admission check");
                    return Ok(wait.retry_at);
                }
            }
        }
        wait.pinned_route
            .as_mut()
            .expect("pinned account wait")
            .owner_notified = true;
        Ok(wait.retry_at)
    }

    pub async fn spec_runtime_spec_drive_rounds_pending_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        self.select_and_enter_fanout(ports.clone(), snapshot).await
    }

    /// These components describe the first-round member template. Routing sizes
    /// only the evidence; the specification and rulings are additional prompt
    /// text, outside that routing measurement.
    pub fn spec_seating_components(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Value, ManagerOpError> {
        if snapshot.consult.kind != ConsultKind::Spec {
            return Ok(Value::Null);
        }
        let campaign = ports
            .store()
            .get_campaign(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::corrupt("spec campaign missing while measuring package")
            })?;
        let document = stored_spec_document(&campaign)?;
        let decisions = ports
            .store()
            .list_spec_decisions(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        let rulings = campaign_normative_rulings(&campaign, &decisions)?;
        let mut document_text = String::new();
        let mut ruling_sections = String::new();
        for (section, body) in document
            .sections
            .iter()
            .filter(|(section, _)| spec_member_section_visible(section))
        {
            if section.starts_with("chair_rulings") {
                ruling_sections.push_str(body.trim());
            } else {
                document_text.push_str(body.trim());
            }
        }
        let ruling_table = SpecMemberRulings::new(&document, &rulings).table();
        let template = caller_context_prompt(
            campaign.panel_context.as_deref(),
            render_spec_member_package_with_ledger(
                &document,
                None,
                &rulings,
                "",
                None,
                &BTreeMap::new(),
                0,
                campaign.spec_round_cap,
            ),
        );
        let scaffold = template
            .len()
            .saturating_sub(document_text.len() + ruling_sections.len() + ruling_table.len());
        let size = |text: &str| json!({"bytes":text.len(),"estimatedTokens":estimate_tokens(text)});
        let member_system = ports
            .store()
            .list_campaign_role_pins(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .find(|pin| pin.role_id == "spec.member")
            .map(|pin| size(&pin.bytes_utf8));
        Ok(
            json!({"document":size(&document_text),"rulingSections":size(&ruling_sections),"rulingTable":size(&ruling_table),"promptScaffoldingBytes":scaffold,"templateWithoutEvidence":size(&template),"memberSystem":member_system,"includedInRoutingPackageTokens":false}),
        )
    }

    /// Run the targeted gather for the previous round's needs_evidence findings
    /// before this round's panel is seated. Returns true while the gather holds the
    /// panel back. The outcome row is written once per asking round, so a restart
    /// resumes a live attempt or proceeds and never gathers twice. The gather is
    /// optional: a failure or a spent budget carries the questions unanswered with
    /// the reason, and the round proceeds on the evidence it has.
    pub async fn drive_spec_evidence_regather(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        use crate::spec::regather::{
            spec_regather_questions, SpecRegatherSpend, SPEC_EVIDENCE_REGATHER_BUDGET_REASON,
            SPEC_EVIDENCE_REGATHER_SUBJECT,
        };
        let round = snapshot.consult.round;
        if round == 0 || spec_is_mint_only_refire(&snapshot.consult) {
            return Ok(false);
        }
        let campaign_id = snapshot.consult.consult_id.as_str();
        let source_round = round - 1;
        if ports
            .store()
            .get_spec_evidence_regather(campaign_id, source_round)
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            return Ok(false);
        }
        // A seat of this round already reads the evidence it was prepared with;
        // changing the package under it would split the round across two packages.
        if snapshot.attempts.iter().any(|attempt| {
            attempt.phase == ConsultPhase::Fanout
                && attempt.round == round
                && member_slot(&attempt.subject_key).is_some()
        }) {
            return Ok(false);
        }
        let rounds = ports
            .store()
            .list_spec_rounds(campaign_id)
            .map_err(ManagerOpError::store)?;
        let Some(asking) = rounds.iter().find(|record| record.round == source_round) else {
            return Ok(false);
        };
        let findings = serde_json::from_str::<Vec<SpecFinding>>(&asking.findings_json)
            .map_err(|error| ManagerOpError::corrupt(format!("spec round findings: {error}")))?;
        let questions = spec_regather_questions(source_round, &findings);
        if questions.is_empty() {
            return Ok(false);
        }
        let record_without_evidence = |attempt_id: Option<&str>,
                                       outcome: &str,
                                       reason: &str|
         -> Result<bool, ManagerOpError> {
            ports
                .store()
                .record_spec_evidence_regather_without_evidence(
                    campaign_id,
                    source_round,
                    attempt_id,
                    outcome,
                    &questions,
                    reason,
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
            eprintln!(
                    "[spec] WARN: {campaign_id} round {round} proceeds without its targeted gather: {reason}"
                );
            Ok(false)
        };
        let current = snapshot
            .attempts
            .iter()
            .filter(|attempt| {
                attempt.phase == ConsultPhase::Fanout
                    && attempt.round == round
                    && attempt.subject_key == SPEC_EVIDENCE_REGATHER_SUBJECT
            })
            .max_by_key(|attempt| (attempt.attempt_n, attempt.created_at));
        let Some(current) = current else {
            if SpecRegatherSpend::of(snapshot.attempts.iter()).exhausted() {
                return record_without_evidence(
                    None,
                    "budget_spent",
                    SPEC_EVIDENCE_REGATHER_BUDGET_REASON,
                );
            }
            return match self
                .prepare_spec_evidence_regather_attempt(
                    ports.clone(),
                    snapshot,
                    source_round,
                    &questions,
                )
                .await
            {
                Ok(_) => Ok(true),
                Err(error)
                    if prefrontal_base::routing_wait::RoutingWait::select_for_review(
                        &error.message,
                        0,
                        None,
                    )
                    .is_some() =>
                {
                    Err(error)
                }
                Err(error) => record_without_evidence(
                    None,
                    "failed",
                    &format!(
                        "the targeted gather could not be prepared: {}",
                        error.message
                    ),
                ),
            };
        };
        match current.state {
            LlmAttemptState::Prepared
            | LlmAttemptState::Sent
            | LlmAttemptState::Canceling
            | LlmAttemptState::Superseded => Ok(true),
            // A provider refusal is not resent to the same model; the round goes on without
            // the targeted evidence, with the refusal named.
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if current.attempt_n < 2
                    && !prefrontal_base::worker_liveness::attempt_error_is_provider_refused(
                        current.error_json.as_deref(),
                    ) =>
            {
                self.create_consult_successor(ports.as_ref(), &snapshot.consult, current)?;
                Ok(true)
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead => record_without_evidence(
                Some(&current.attempt_id),
                "failed",
                &format!(
                    "the targeted gather failed after {} attempts: {}",
                    current.attempt_n,
                    spec_merge_last_attempt_error(current)
                ),
            ),
            LlmAttemptState::Canceled => record_without_evidence(
                Some(&current.attempt_id),
                "failed",
                "the targeted gather attempt was canceled",
            ),
            // The harvest writes the outcome row in the same transaction that
            // settles the attempt, so a replied attempt without a row was settled by
            // another writer; its answers are unknown.
            LlmAttemptState::Replied => record_without_evidence(
                Some(&current.attempt_id),
                "failed",
                "the targeted gather replied without a stored outcome",
            ),
        }
    }

    pub fn spec_evidence_regather_route_input(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> Result<RouteSelectInput, ManagerOpError> {
        let parse = |raw: &str| -> Result<Vec<String>, ManagerOpError> {
            serde_json::from_str(raw).map_err(|error| ManagerOpError::corrupt(error.to_string()))
        };
        Ok(RouteSelectInput {
            project_root: Some(snapshot.consult.caller_directory.clone()),
            tier_consumer: None,
            service_tier: None,
            target_agent: "explore".to_string(),
            consumer: Some(prefrontal_core::module_name!(".athena.gather").to_string()),
            executor: Some(WorkerSubstrate::Broca),
            workload: Some("sidekick.gather".to_string()),
            completion: Some(CompletionKind::SubmitTool),
            pin: None,
            pin_origin: None,
            pin_fallback: None,
            requirements: json!({ "iq": 30, "eq": 0 }),
            available_models: parse(&snapshot.consult.available_models_json)?,
            substrate: Some(WorkerSubstrate::Broca),
            exclude_route_keys: parse(&snapshot.consult.exclude_route_keys_json)?,
            required_capabilities: None,
            subscription_keys: parse(&snapshot.consult.subscription_keys_json)?,
            prefer_prompt_cache: true,
            task_id: Some(snapshot.consult.consult_id.clone()),
            task_ref: None,
            parent_session_id: snapshot.consult.caller_session.clone(),
            send_id: None,
            concurrency_slots: None,
        })
    }

    /// Prepare the targeted gather: the campaign's gather role at the pinned
    /// evidence checkout, asked only the given questions, in the fanout phase of the
    /// round it feeds. The question list rides in the registry context so the
    /// harvest can map answers back to ledger coordinates.
    pub async fn prepare_spec_evidence_regather_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        source_round: i64,
        questions: &[prefrontal_core_store::SpecRegatherQuestion],
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        #[cfg(any(test, feature = "test-support"))]
        let scripted_route = if prefrontal_base::test_mode::active() {
            let route_key = crate::spec::regather::spec_regather_route_for_test()
                .ok_or_else(|| ManagerOpError::executor("no test gather route"))?;
            Some((
                route_key,
                json!({}),
                String::new(),
                "test-regather".to_string(),
                prefrontal_base::routing_cooldown::DecisionSurface::Legacy,
            ))
        } else {
            None
        };
        #[cfg(not(any(test, feature = "test-support")))]
        let scripted_route = None;
        let (route_key, prompt_params, capacity_key, decision_id, decision_surface) =
            if let Some(route) = scripted_route {
                route
            } else {
                let selection = self
                    .ctx
                    .route_cooldown_recorder
                    .select_route(self.spec_evidence_regather_route_input(snapshot)?)
                    .await
                    .map_err(crate::consult::runtime::fresh_selection_error)?;
                let selected = selection.selected;
                (
                    selected.route_key,
                    selected.prompt_params,
                    selected.capacity_key,
                    selection.decision_id,
                    selection.decision_surface,
                )
            };
        let root = self
            .evidence_read_root(ports.as_ref(), &snapshot.consult)
            .await?;
        let execution_questions = crate::spec::regather::spec_regather_execution_questions(
            questions,
            &snapshot.consult.repository_root(),
            &root.to_string_lossy(),
        );
        #[cfg(any(test, feature = "test-support"))]
        let scripted = if prefrontal_base::test_mode::active() {
            Some(
                crate::spec::spec_merge_catalog_for_test()
                    .ok_or_else(|| ManagerOpError::executor("no test AFT catalog"))?,
            )
        } else {
            None
        };
        #[cfg(not(any(test, feature = "test-support")))]
        let scripted = None;
        let tools = if let Some(scripted) = scripted {
            scripted
        } else {
            self.aft_tool_catalog(&root).await?.tools
        };
        if tools.is_empty() {
            return Err(ManagerOpError::executor(
                "AFT read-tool catalog is unavailable",
            ));
        }
        let max_package_tokens = self
            .frozen_panel_package_ceiling(ports.as_ref(), snapshot)?
            .map(|ceiling| ceiling.tokens);
        let remaining_package_tokens = max_package_tokens
            .map(|_| self.remaining_consult_package_budget(ports.as_ref(), snapshot, &root))
            .transpose()?;
        let context = ConsultGatherRegistryContext {
            excluded_prefixes: crate::gather_evidence::runtime::spec_evidence_exclusions(
                &snapshot.consult,
            ),
            git_head: git_head_for_directory(&root).ok(),
            gather_root: Some(root),
            allowed_source_tools: Some(gather_allowed_source_tools(&tools)),
            max_package_tokens: remaining_package_tokens,
            frozen_excerpts: crate::gather_evidence::runtime::frozen_excerpt_manifest(
                &snapshot.consult,
            )?,
        };
        let mut context_json: Value =
            serde_json::from_str(&consult_gather_context_json(&context, max_package_tokens)?)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        context_json[crate::spec::regather::SPEC_REGATHER_QUESTIONS_CONTEXT_KEY] = json!(questions);
        context_json[crate::spec::regather::SPEC_REGATHER_SOURCE_ROUND_CONTEXT_KEY] =
            json!(source_round);
        let (material, dynamic_message) = crate::spec::gather::spec_gather_role_leg(
            ports.store().as_ref(),
            &snapshot.consult.consult_id,
            crate::spec::regather::spec_regather_prompt(&execution_questions),
            &ports.require_live_tool_catalog("broca")?,
        )
        .map_err(|wire_err| ManagerOpError {
            code: wire_err.code,
            message: wire_err.message,
        })?;
        let registry_context_json = route_metadata_json(
            Some(context_json.to_string()),
            &route_key,
            (!capacity_key.is_empty()).then_some(capacity_key.as_str()),
            Some(decision_id.as_str()),
            decision_surface,
            prompt_params["project_id"].as_str(),
        );
        self.prepare_consult_attempt(
            ports.clone(),
            &snapshot.consult,
            ConsultPhase::Fanout,
            snapshot.consult.round,
            crate::spec::regather::SPEC_EVIDENCE_REGATHER_SUBJECT,
            1,
            &route_key,
            prompt_params,
            dynamic_message.as_str().to_string(),
            Some(crate::spec::gather::spec_gather_system_prompt(
                &material,
                max_package_tokens,
            )),
            Value::Array(tools),
            None,
            registry_context_json,
        )
    }

    /// Slots of the current round's panel whose re-seat routing refuses right now.
    ///
    /// A seat that returned no verdict last round is asked about before it is sent
    /// again, the same way round 0 seated the panel: route.select_panel with the
    /// seats as explicit roster pins, judged against the substrate that sends. A
    /// seat routing does not admit (provider wall, cooldown or quota, backoff,
    /// unavailable, capability) is skipped this round and asked about again next
    /// round. Routing exempts roster pins from the operator's and the caller's
    /// exclusion lists by design, so an exclusion added after the campaign started
    /// does not refuse a pinned seat here, exactly as it would not at round 0.
    /// Routing being unreachable fails open: the seat is sent as before. A refusal
    /// is frozen for this round; a later drive cannot silently change its seating.
    pub async fn spec_refused_reseat_slots(
        &self,
        snapshot: &ConsultSnapshot,
        members: &[Option<PanelMember>],
    ) -> Result<BTreeMap<usize, Value>, ManagerOpError> {
        let candidates = crate::spec::panel_carry::reseat_candidates(
            members,
            snapshot.consult.round,
            &snapshot.attempts,
            &snapshot.member_verdicts,
        );
        let candidates = candidates
            .into_iter()
            .filter(|(slot, member)| {
                snapshot
                    .attempts
                    .iter()
                    .filter(|attempt| {
                        attempt.phase == ConsultPhase::Fanout
                            && attempt.round == snapshot.consult.round - 1
                            && member_slot(&attempt.subject_key) == Some(*slot)
                    })
                    .max_by_key(|attempt| (attempt.created_at, attempt.attempt_n))
                    .is_none_or(|attempt| {
                        attempt.subject_key == format!("slot{slot}:{}", member.route_key)
                    })
            })
            .collect::<Vec<_>>();
        let frozen = snapshot
            .panel_round
            .as_ref()
            .map(|panel| crate::consult::panel_seating::input(&snapshot.consult.consult_id, panel))
            .map(|panel| crate::consult::panel_seating::causes(&panel))
            .unwrap_or_default()
            .into_iter()
            .filter(|cause| cause["round"] == snapshot.consult.round && cause["notSeated"] == true)
            .filter_map(|cause| {
                Some((
                    cause["slot"]
                        .as_str()?
                        .strip_prefix("slot")?
                        .parse::<usize>()
                        .ok()?,
                    cause,
                ))
            })
            .collect::<BTreeMap<_, _>>();
        // Public panel seats already own admission decisions; another panel read
        // would create unrelated decisions instead of revalidating those seats.
        let candidates = candidates
            .into_iter()
            .filter(|(slot, member)| {
                !frozen.contains_key(slot) && member.prompt_params.get("routing_answer").is_none()
            })
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return Ok(frozen);
        }
        let capacity_of = |route_key: &str| {
            capacity_from_route_key(route_key).unwrap_or_else(|| route_key.to_string())
        };
        let parse = |raw: &str| serde_json::from_str::<Vec<String>>(raw).unwrap_or_default();
        let class = executed_plan(snapshot)
            .map(|plan| normalized_panel_class(&plan.class).to_string())
            .unwrap_or_else(|_| "SPEC".to_string());
        let selection = self
            .ctx
            .route_cooldown_recorder
            .select_legacy_panel(RouteSelectPanelInput {
                consumer: prefrontal_core::module_name!(".athena").to_string(),
                project_root: Some(snapshot.consult.caller_directory.clone()),
                // This only checks availability of frozen seats that produced no
                // verdict in the prior round. Round zero applies the whole-package
                // constraint in select_round_zero_panel; later checks must not
                // substitute models behind the campaign's frozen panel record.
                package_tokens: None,
                task_id: snapshot.consult.consult_id.clone(),
                seed: None,
                substrate: WorkerSubstrate::Broca,
                panel_spec: json!({
                    "size": candidates.len().clamp(1, 8),
                    "iqFloor": 0.0,
                    "diversity": "none",
                    "class": class,
                }),
                exclude_route_keys: parse(&snapshot.consult.exclude_route_keys_json),
                required_capabilities: None,
                available_models: parse(&snapshot.consult.available_models_json),
                subscription_keys: parse(&snapshot.consult.subscription_keys_json),
                send_id: None,
            })
            .await;
        match selection {
            Ok(selection) => {
                let admitted = selection
                    .members
                    .iter()
                    .map(|member| member.route_key.clone())
                    .collect::<Vec<_>>();
                let refused = crate::spec::panel_carry::refused_reseat_slots(
                    &candidates,
                    &admitted,
                    capacity_of,
                );
                // A timed shortfall is selected again without freezing the refusal.
                if !refused.is_empty() {
                    if let Some(error) = panel_model_wait_error(selection.shortfall.as_ref()) {
                        return Err(ManagerOpError::executor(error));
                    }
                }
                let mut causes = frozen;
                for (slot, member) in candidates.iter().filter(|(slot, _)| refused.contains(slot)) {
                    let mut cause = selection.shortfall.as_ref().and_then(|value| value["causes"].as_array())
                        .and_then(|causes| causes.iter().find(|cause| cause["model"].as_str().is_some_and(|model| capacity_of(model) == capacity_of(&member.route_key))))
                        .cloned().unwrap_or_else(|| json!({"reason":"routing_refused","detail":"routing did not admit the requested seat"}));
                    cause["model"] = json!(member.route_key);
                    cause["slot"] = json!(format!("slot{slot}"));
                    cause["round"] = json!(snapshot.consult.round);
                    cause["notSeated"] = json!(true);
                    causes.insert(*slot, cause);
                }
                Ok(causes)
            }
            Err(error) if selection_wait_error(&error) => Err(ManagerOpError::executor(error)),
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: spec {} round {}: re-seat routing check failed, seating anyway: {error}",
                    snapshot.consult.consult_id, snapshot.consult.round
                );
                Ok(frozen)
            }
        }
    }

    pub async fn spec_runtime_spec_drive_fanout_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        match self
            .spec_drive_owner_loop_parked_seam(ports.as_ref(), snapshot)
            .await?
        {
            OwnerLoopParkDrive::Waiting => {
                return self
                    .end_spec_owner_loop_park_with_no_way_forward(ports.as_ref(), snapshot)
                    .await;
            }
            OwnerLoopParkDrive::Advanced => return Ok(true),
            OwnerLoopParkDrive::NotParked | OwnerLoopParkDrive::Resume => {}
        }
        if self.ask_spec_leg_again(ports.as_ref(), snapshot, ConsultPhase::Fanout)? {
            return Ok(false);
        }
        if self
            .drive_spec_ruling_application(ports.clone(), snapshot)
            .await?
        {
            return Ok(false);
        }
        if self
            .drive_spec_evidence_regather(ports.clone(), snapshot)
            .await?
        {
            return Ok(false);
        }
        let Some(seated_snapshot) = self
            .reconcile_member_seating(ports.as_ref(), snapshot, None)
            .await?
        else {
            return Ok(false);
        };
        let snapshot = &seated_snapshot;
        let panel = snapshot
            .panel_round
            .as_ref()
            .ok_or_else(|| ManagerOpError::corrupt("spec fanout has no panel"))?;
        let members: Vec<Option<PanelMember>> = serde_json::from_str(&panel.panel_json)
            .map_err(|error| ManagerOpError::corrupt(format!("spec panel: {error}")))?;
        let attempts = phase_attempts(snapshot, ConsultPhase::Fanout)
            .into_iter()
            .filter(|attempt| attempt.round == snapshot.consult.round)
            .filter(|attempt| attempt.subject_key != SPEC_RULING_APPLICATION_SUBJECT)
            .filter(|attempt| attempt.subject_key != crate::spec::SPEC_EVIDENCE_REGATHER_SUBJECT)
            .collect::<Vec<_>>();
        let owner_dropped = crate::spec::panel_carry::owner_dropped_slots(
            &snapshot.attempts,
            snapshot.consult.round,
            |id| AskStore::get(ports.store().as_ref(), id).ok().flatten(),
        );
        let refused_reseats = self.spec_refused_reseat_slots(snapshot, &members).await?;
        let mut frozen_panel =
            crate::consult::panel_seating::input(&snapshot.consult.consult_id, panel);
        for cause in refused_reseats.values() {
            crate::consult::panel_seating::add_cause(&mut frozen_panel, cause.clone()).map_err(
                |error| ManagerOpError::corrupt(format!("spec panel shortfall: {error}")),
            )?;
        }
        crate::consult::panel_seating::count_seated(
            &mut frozen_panel,
            members.iter().flatten().count(),
        )
        .map_err(|error| ManagerOpError::corrupt(format!("spec panel shortfall: {error}")))?;
        let Some(seated_snapshot) =
            self.freeze_member_seating(ports.as_ref(), snapshot, frozen_panel)?
        else {
            return Ok(false);
        };
        let snapshot = &seated_snapshot;
        // Every route this campaign has already seated or tried: a seat the provider
        // refused moves to the first stored spare of its own phase outside that set.
        let panel_rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let mut consumed_routes = consult_used_routes(snapshot, &panel_rounds);
        for member in members.iter().flatten() {
            consumed_routes.extend(capacity_from_route_key(&member.route_key));
            consumed_routes.insert(member.route_key.clone());
        }
        let mut waiting = false;
        let mut replied = 0usize;
        let mut partial_slots = BTreeSet::new();
        let mut dropped = Vec::new();
        let mut replacement_waits = Vec::new();
        let mut runtime_panel = crate::consult::panel_seating::input(
            &snapshot.consult.consult_id,
            snapshot.panel_round.as_ref().unwrap(),
        );
        let mut preparation = SeatPreparation::new(snapshot, &panel_rounds);
        for (slot, member) in members.iter().enumerate() {
            let Some(member) = member.as_ref() else {
                continue;
            };
            let slot_attempts = attempts
                .iter()
                .copied()
                .filter(|attempt| member_slot(&attempt.subject_key) == Some(slot))
                .collect::<Vec<_>>();
            let leaf = leaf_slot_attempt(&slot_attempts);
            if owner_dropped.contains(&slot)
                && leaf.is_some_and(|attempt| {
                    matches!(
                        attempt.state,
                        LlmAttemptState::Failed | LlmAttemptState::Dead
                    )
                })
            {
                // The owner released this seat, so its terminal attempt must not re-enter the ladder.
                continue;
            }
            if leaf.is_some_and(|attempt| partial::owns_partial(attempt, &snapshot.member_verdicts))
            {
                partial_slots.insert(slot);
                replied += 1;
                continue;
            }
            if refused_reseats.contains_key(&slot) {
                // Routing refuses this seat's route right now: skip it for the round.
                // It stays on the stored panel and is asked about again next round.
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] spec {} round {}: seat slot{slot} {} not re-seated (routing refuses its route)",
                    snapshot.consult.consult_id, snapshot.consult.round, member.route_key
                );
                if let Some(leaf) = leaf {
                    dropped.push((slot, leaf));
                }
                continue;
            }
            let Some(current) = leaf else {
                self.prepare_member_attempt_in_visit(
                    ports.clone(),
                    &mut preparation,
                    slot,
                    member,
                    None,
                    1,
                    true,
                )
                .await?;
                waiting = true;
                continue;
            };
            if let Some(refusal) = PreStartSeatRefusal::of(current) {
                if self
                    .reseat_review_seat(
                        ports.clone(),
                        &mut preparation,
                        &members,
                        slot,
                        &slot_attempts,
                        current,
                        refusal,
                    )
                    .await?
                {
                    return Ok(false);
                }
                dropped.push((slot, current));
                continue;
            }
            let pause_exceeds_deadline =
                account_seat_budget_spent(current, ports.recovery_clock().now_ms());
            match current.state {
                LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling => {
                    waiting = true;
                }
                LlmAttemptState::Failed | LlmAttemptState::Dead
                    if (current.attempt_n < 2
                        || attempt_error_code(current).as_deref()
                            == Some("output_exhausted_without_answer"))
                        && output_exhaustion_allows_step_down(current)
                        && !pause_exceeds_deadline
                        && !crate::consult::panel_seating::permanent_member_failure(current)
                        && spec_member_failure_is_retryable(current.error_json.as_deref()) =>
                {
                    self.create_consult_successor(ports.as_ref(), &snapshot.consult, current)?;
                    waiting = true;
                }
                // The provider refused the seat's input on safety grounds. The same model
                // refuses the same input again, so the seat is never resent to it: the slot
                // is re-seated on the next routed model, or, with no runner-up left, dropped
                // for the round like a dead seat. The round's record names the refusal.
                LlmAttemptState::Failed | LlmAttemptState::Dead
                    if prefrontal_base::worker_liveness::attempt_error_is_provider_refused(
                        current.error_json.as_deref(),
                    ) || pause_exceeds_deadline
                        || attempt_error_code(current).as_deref()
                            == Some("output_exhausted_without_answer") =>
                {
                    let spares = phase_spares(
                        &panel.runner_up_json,
                        seat_phase(panel.selection_meta_json.as_deref(), slot),
                    )
                    .map_err(ManagerOpError::corrupt)?;
                    let seated_families = members
                        .iter()
                        .enumerate()
                        .filter(|(other, _)| *other != slot)
                        .filter_map(|(_, member)| member.as_ref()?.family.clone())
                        .collect::<BTreeSet<_>>();
                    let spare = self
                        .first_uncooled_runner_up(&snapshot.consult, slot, &spares, |candidate| {
                            spare_may_fill_seat(candidate, &consumed_routes, &seated_families)
                        })
                        .await;
                    let spare = if pause_exceeds_deadline
                        && !matches!(spare, Ok(Some(_)))
                        && !spare.as_ref().err().is_some_and(|error| {
                            prefrontal_base::routing_wait::is_routing_outage(error)
                        }) {
                        let routed = self
                            .routed_member_reseat(
                                ports.as_ref(),
                                snapshot,
                                slot,
                                member,
                                &consumed_routes,
                                &seated_families,
                            )
                            .await;
                        finish_reseat(routed, spare.err())
                    } else {
                        spare
                    };
                    let spare = match spare {
                        Err(error) if pause_exceeds_deadline && selection_wait_error(&error) => {
                            replacement_waits.push(error);
                            dropped.push((slot, current));
                            continue;
                        }
                        other => other.map_err(ManagerOpError::executor)?,
                    };
                    if let Some(mut spare) = spare {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] spec {} round {}: seat slot{slot} {} refused by its provider; re-seated on {}",
                            snapshot.consult.consult_id,
                            snapshot.consult.round,
                            current.subject_key,
                            spare.route_key
                        );
                        consumed_routes.insert(spare.route_key.clone());
                        consumed_routes.extend(capacity_from_route_key(&spare.route_key));
                        spare.temperature = member.temperature;
                        self.prepare_member_attempt_in_visit(
                            ports.clone(),
                            &mut preparation,
                            slot,
                            &spare,
                            Some(&current.subject_key),
                            1,
                            true,
                        )
                        .await?;
                        waiting = true;
                    } else {
                        crate::consult::panel_seating::add_cause(&mut runtime_panel, json!({"model": member.route_key,"slot":format!("slot{slot}"),"reason":"no_replacement_available","detail":format!("no unconsumed, uncooled runner-up satisfies the family rules after {}", attempt_error_code(current).unwrap_or_default()),"round":snapshot.consult.round}))
                            .map_err(|error| ManagerOpError::corrupt(format!("spec panel shortfall: {error}")))?;
                        dropped.push((slot, current));
                    }
                }
                // A dead seat is dropped for the round rather than retried.
                LlmAttemptState::Failed | LlmAttemptState::Dead => dropped.push((slot, current)),
                // A canceled attempt was settled by its parent's terminalization: no
                // successor (the cancel came from above, not from the attempt failing).
                LlmAttemptState::Canceled => {}
                LlmAttemptState::Replied => {
                    if snapshot.member_verdicts.iter().any(|verdict| {
                        verdict.round == snapshot.consult.round
                            && verdict.member_key == current.subject_key
                    }) {
                        replied += 1;
                    } else {
                        waiting = true;
                    }
                }
                LlmAttemptState::Superseded => waiting = true,
            }
        }
        crate::consult::panel_seating::count_seated(
            &mut runtime_panel,
            members.iter().flatten().count(),
        )
        .map_err(|error| ManagerOpError::corrupt(format!("spec panel shortfall: {error}")))?;
        if self
            .freeze_member_seating(ports.as_ref(), snapshot, runtime_panel)?
            .is_none()
        {
            return Ok(false);
        }
        if waiting {
            return Ok(false);
        }
        for (slot, leaf) in dropped {
            match partial::record_dropped_partial(ports.store(), leaf)? {
                Some(PartialMemberVerdictOutcome::Recorded) => {
                    partial_slots.insert(slot);
                    replied += 1;
                }
                Some(PartialMemberVerdictOutcome::PanelNotSettled) => return Ok(false),
                None => {}
            }
        }
        if let Some(rejected) = attempts.iter().copied().find(|attempt| {
            attempt.attempt_n >= 2
                && attempt.state == LlmAttemptState::Failed
                // The decode park reports a lost reviewer, not a partial survivor.
                && !member_slot(&attempt.subject_key).is_some_and(|slot| {
                    partial_slots.contains(&slot) || owner_dropped.contains(&slot)
                })
                && attempt.error_json.as_deref().is_some_and(|error| {
                    error.contains("member_reply_schema")
                        || error.contains("member_reply_invalid")
                        || error.contains("member_reply_unparseable")
                })
        }) {
            if self.park_spec_decode_refusal(ports.as_ref(), snapshot, rejected, now_ms())? {
                return Ok(false);
            }
        }
        if replied == 0 {
            finish_reseat(Ok(None), replacement_waits).map_err(ManagerOpError::executor)?;
            let phase = CampaignPhase::Fanout;
            let outcome = self
                .cancel_spec_and_publish_failure(
                    ports.as_ref(),
                    snapshot,
                    phase,
                    "spec_panel_exhausted",
                )
                .await?;
            return Ok(matches!(outcome, MutationOutcome::Applied));
        }
        let campaign =
            self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
        let entered = ports.store().enter_spec_merge(&EnterSpecMergeInput {
            campaign_id: snapshot.consult.consult_id.clone(),
            expected_generation: campaign.lease_generation,
            expected_phase_epoch: snapshot.consult.phase_epoch,
            round: snapshot.consult.round,
            now: now_ms(),
        })?;
        Ok(matches!(entered, MutationOutcome::Applied))
    }
}

pub fn default_spec_iq_floor() -> f64 {
    80.0
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecRoundSeatHonesty {
    pub replacements: String,
    pub requested: usize,
    pub seated: usize,
    pub prior_seated: Option<usize>,
}

pub fn spec_round_seat_honesty(
    snapshot: &ConsultSnapshot,
    panel_rounds: &[PanelRoundRecord],
    lineage_prior_seated: Option<usize>,
) -> Option<SpecRoundSeatHonesty> {
    let current = snapshot.panel_round.as_ref()?;
    let requested = prefrontal_core::consult::plan_view::seated_policy_width_json(
        current.selection_meta_json.as_deref(),
    )
    .ok()
    .flatten()
    .or_else(|| executed_plan(snapshot).ok()?.panel_spec.size)?
    .max(1);
    let seated = serde_json::from_str::<Vec<Option<Value>>>(&current.panel_json)
        .ok()?
        .iter()
        .flatten()
        .count();
    let prior_seated = current
        .round
        .checked_sub(1)
        .and_then(|prior_round| {
            panel_rounds
                .iter()
                .find(|panel| panel.round == prior_round)
                .and_then(|panel| {
                    serde_json::from_str::<Vec<Option<Value>>>(&panel.panel_json).ok()
                })
                .map(|slots| slots.iter().flatten().count())
        })
        .or(lineage_prior_seated);
    Some(SpecRoundSeatHonesty {
        replacements: package_replacement_text(current.selection_meta_json.as_deref()),
        requested,
        seated,
        prior_seated,
    })
}

pub fn render_spec_round_seat_honesty(
    seating: Option<&SpecRoundSeatHonesty>,
    include_comparability_caveat: bool,
) -> String {
    let Some(seating) = seating else {
        return String::new();
    };
    let mut lines = Vec::new();
    if !seating.replacements.is_empty() {
        lines.push(format!("Panel seating: {}", seating.replacements));
    }
    if seating.seated != seating.requested {
        lines.push(format!(
            "seated {} of {} requested (size_reduced)",
            seating.seated, seating.requested
        ));
    }
    if include_comparability_caveat
        && seating
            .prior_seated
            .is_some_and(|prior| prior != seating.seated)
    {
        lines.push(
            "finding counts are not comparable across rounds with different seat counts"
                .to_string(),
        );
    }
    lines.join("\n")
}

pub fn request_rejection_notes(budget: &Value) -> Vec<String> {
    ["rejections", "schema_rejections"]
        .into_iter()
        .flat_map(|key| {
            budget
                .get(key)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(Value::to_string)
        })
        .collect()
}

pub fn append_request_notes_with_budget(
    package: &str,
    correction_digest: &str,
    notes: &[String],
    max_tokens: usize,
) -> String {
    for omitted in 0..=notes.len() {
        let mut candidate = correction_digest.to_string();
        candidate.push_str("\n## Request Notes\n\n");
        if omitted > 0 {
            candidate.push_str(&format!("- …{omitted} earlier notes omitted\n"));
        }
        for note in &notes[omitted..] {
            candidate.push_str("- ");
            candidate.push_str(note);
            candidate.push('\n');
        }
        if crate::consult::named_paths::estimated_tokens((package.len() + candidate.len()) as u64)
            as usize
            <= max_tokens
        {
            return candidate;
        }
    }
    correction_digest.to_string()
}

pub fn spec_member_first_sentence(text: &str) -> &str {
    let end = text
        .char_indices()
        .find_map(|(index, character)| {
            let end = index + character.len_utf8();
            (matches!(character, '.' | '!' | '?')
                && text[end..].chars().next().is_none_or(char::is_whitespace))
            .then_some(end)
        })
        .unwrap_or(text.len());
    &text[..end]
}

pub fn spec_member_table_cell(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace('|', "\\|")
}

/// Render only the merged specification so superseded draft alternatives cannot
/// be mistaken for live requirements. Sorted keys keep unchanged bytes stable.
///
/// The body is exactly the fold's sections, the same document the aggregator
/// folds and can edit. Intent travels as the fold's own `intent` section (the
/// draft parser always seeds one); the draft file's intent is never rendered,
/// because on a refire it predates the chair rulings and would show reviewers
/// a superseded intent that no merge can see or correct.
#[cfg(any(test, feature = "test-support"))]
pub fn render_spec_member_package(
    document: &SpecDocument,
    previous: Option<&SpecDocument>,
    rulings: &[SpecNormativeRuling],
    evidence: &str,
    carried: Option<(i64, &[SpecFinding])>,
    round: i64,
    cap: i64,
) -> String {
    render_spec_member_package_with_ledger(
        document,
        previous,
        rulings,
        evidence,
        carried,
        &BTreeMap::new(),
        round,
        cap,
    )
}

/// `regathered` is how the targeted gather between the rounds settled carried
/// findings, by ledger coordinate: an answered finding leaves the carried ledger
/// (its evidence is now in the package), and an unanswered one is carried with the
/// gather's reason.
#[allow(clippy::too_many_arguments)]
pub fn render_spec_member_package_with_ledger(
    document: &SpecDocument,
    previous: Option<&SpecDocument>,
    rulings: &[SpecNormativeRuling],
    evidence: &str,
    carried: Option<(i64, &[SpecFinding])>,
    regathered: &BTreeMap<String, crate::spec::regather::SpecRegatherDisposition>,
    round: i64,
    cap: i64,
) -> String {
    let rulings = SpecMemberRulings::new(document, rulings);
    let mut markdown = "# Specification".to_string();
    for (section, body) in document
        .sections
        .iter()
        .filter(|(section, _)| spec_member_section_visible(section))
    {
        markdown.push_str(&format!("\n\n## {section}\n\n{}", body.trim()));
        markdown.push_str(&rulings.section_tag(section));
    }
    let round_block = spec_member_round_block(document, previous, carried, regathered, round, cap);
    format!(
        "{markdown}\n\nRULINGS IN FORCE\n{}\n\nEVIDENCE PACKAGE\n{evidence}\n\n{round_block}",
        rulings.table()
    )
}

/// A later spec round appended to the seat's previous prompt, which is kept byte
/// for byte so the provider can reuse its cached prefix. Each section the fold
/// changed since the previous round is appended as a new version that names the
/// earlier one it replaces; the rulings table is appended only when it changed;
/// then the evidence gathered since and this round's block.
#[allow(clippy::too_many_arguments)]
pub fn render_spec_member_appended_package(
    previous_prompt: &str,
    document: &SpecDocument,
    shown_last_round: &SpecDocument,
    previous: Option<&SpecDocument>,
    rulings: &[SpecNormativeRuling],
    evidence_increment: &str,
    carried: Option<(i64, &[SpecFinding])>,
    regathered: &BTreeMap<String, crate::spec::regather::SpecRegatherDisposition>,
    round: i64,
    cap: i64,
) -> String {
    let rulings = SpecMemberRulings::new(document, rulings);
    let mut prompt = previous_prompt.to_string();
    let changed = spec_member_changed_sections(document, shown_last_round);
    if !changed.is_empty() {
        prompt.push_str(&format!("\n\nSPECIFICATION REVISION (round {round})"));
        for section in changed {
            match document.sections.get(section) {
                Some(body) => {
                    prompt.push_str(&format!(
                        "\n\n## {section} (round {round} version; replaces every earlier `## {section}` above)\n\n{}",
                        body.trim()
                    ));
                    prompt.push_str(&rulings.section_tag(section));
                }
                None => prompt.push_str(&format!(
                    "\n\n## {section} (removed in round {round}; every earlier `## {section}` above is withdrawn)"
                )),
            }
        }
    }
    let table = rulings.table();
    if spec_member_last_rulings_table(previous_prompt) != Some(table.as_str()) {
        prompt.push_str(&format!(
            "\n\nRULINGS IN FORCE (round {round}; replaces every earlier RULINGS IN FORCE table)\n{table}"
        ));
    }
    crate::consult::seat_prompt::append_evidence_increment(&mut prompt, evidence_increment);
    prompt.push_str("\n\n");
    prompt.push_str(&spec_member_round_block(
        document, previous, carried, regathered, round, cap,
    ));
    prompt
}

/// Open questions are the draft's working notes, never shown to reviewers.
pub fn spec_member_section_visible(section: &str) -> bool {
    !section.eq_ignore_ascii_case("open_questions")
}

/// Visible sections whose body differs between the two documents, in order.
pub fn spec_member_changed_sections<'a>(
    document: &'a SpecDocument,
    previous: &'a SpecDocument,
) -> Vec<&'a String> {
    document
        .sections
        .keys()
        .chain(previous.sections.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|section| spec_member_section_visible(section))
        .filter(|section| document.sections.get(*section) != previous.sections.get(*section))
        .collect()
}

/// The body of the newest rulings table in a prompt this renderer wrote earlier.
/// A table always ends at the first blank line, because its cells are collapsed
/// to one line each. If evidence text happened to contain the same heading, the
/// parsed text will not equal the current table and the table is appended again,
/// which is the safe direction.
pub fn spec_member_last_rulings_table(prompt: &str) -> Option<&str> {
    let start = prompt.rfind("\n\nRULINGS IN FORCE")?;
    let body = prompt[start + 2..].split_once('\n')?.1;
    Some(body.split("\n\n").next().unwrap_or(body))
}

/// Rulings ordered by id with the visible sections each one cites.
pub struct SpecMemberRulings<'a> {
    ordered: Vec<&'a SpecNormativeRuling>,
    citations: Vec<BTreeSet<String>>,
}

impl<'a> SpecMemberRulings<'a> {
    fn new(document: &SpecDocument, rulings: &'a [SpecNormativeRuling]) -> Self {
        let mut ordered = rulings.iter().collect::<Vec<_>>();
        ordered.sort_by(|left, right| left.id.cmp(&right.id));
        let citations = ordered
            .iter()
            .map(|ruling| {
                normative_ruling_cited_sections(
                    ruling,
                    document
                        .sections
                        .keys()
                        .filter(|section| spec_member_section_visible(section))
                        .map(String::as_str),
                )
            })
            .collect();
        Self { ordered, citations }
    }

    /// The `[rulings: ...]` line placed under a section, or nothing.
    fn section_tag(&self, section: &str) -> String {
        let ids = self
            .ordered
            .iter()
            .zip(&self.citations)
            .filter(|(_, sections)| sections.contains(section))
            .map(|(ruling, _)| ruling.id.as_str())
            .collect::<Vec<_>>();
        if ids.is_empty() {
            String::new()
        } else {
            format!("\n\n[rulings: {}]", ids.join(", "))
        }
    }

    fn table(&self) -> String {
        let mut table = "id | sections | ruling\n--- | --- | ---".to_string();
        for (ruling, sections) in self.ordered.iter().zip(&self.citations) {
            table.push_str(&format!(
                "\n{} | {} | {}",
                spec_member_table_cell(&ruling.id),
                sections
                    .iter()
                    .map(|section| spec_member_table_cell(section))
                    .collect::<Vec<_>>()
                    .join(", "),
                spec_member_table_cell(&ruling.answer)
            ));
        }
        table
    }
}

/// Everything in a spec member prompt that changes from round to round. It is the
/// last block of every round's prompt, so later rounds only ever append.
pub fn spec_member_round_block(
    document: &SpecDocument,
    previous: Option<&SpecDocument>,
    carried: Option<(i64, &[SpecFinding])>,
    regathered: &BTreeMap<String, crate::spec::regather::SpecRegatherDisposition>,
    round: i64,
    cap: i64,
) -> String {
    let mut delta = Vec::new();
    if let Some(previous) = previous {
        for section in spec_member_changed_sections(document, previous) {
            let digest = previous
                .sections
                .get(section)
                .map(|body| sha256_bytes(body.as_bytes()))
                .unwrap_or_else(|| "absent".to_string());
            delta.push(format!("- {section} | previous {digest}"));
        }
        if delta.is_empty() {
            delta.push("unchanged".to_string());
        }
    } else {
        delta.push("first round".to_string());
    }
    let carried = carried
        .map(|(round, findings)| {
            findings
                .iter()
                .enumerate()
                .filter_map(|(index, finding)| {
                    let coordinate = format!("r{round}#{index}");
                    let settled = match regathered.get(&coordinate) {
                        Some(crate::spec::regather::SpecRegatherDisposition::Answered) => {
                            return None
                        }
                        Some(crate::spec::regather::SpecRegatherDisposition::Unanswered(
                            reason,
                        )) => {
                            format!(
                                " | targeted gather could not answer: {}",
                                spec_member_table_cell(reason)
                            )
                        }
                        None => String::new(),
                    };
                    let detail = match finding.evidence_question() {
                        Some((question, _)) => question,
                        None => spec_member_first_sentence(&finding.detail),
                    };
                    Some(format!(
                        "- {coordinate} | {} | {} | {}{settled}",
                        finding.category.token(),
                        spec_member_table_cell(finding.section.as_deref().unwrap_or("none")),
                        spec_member_table_cell(detail)
                    ))
                })
                .collect::<Vec<_>>()
                .join("\n")
        })
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| "none".to_string());
    format!("ROUND {round} of {cap} (the last ROUND block in this prompt is the one in force)\n\nROUND DELTA\n{}\n\nCARRIED FINDINGS\n{carried}\n\nschema: \"{SPEC_MEMBER_REPLY_SCHEMA_V1}\"\nfindings: [{{id, category, section, blocking, detail, question, where}}], every key on every finding (id, question and where may be null)\nproposed_sections: [{{section, body: replacement Markdown}}]; summary: string", delta.join("\n"))
}

#[cfg(any(test, feature = "test-support"))]
pub fn spec_member_prompt(
    snapshot: &ConsultSnapshot,
    campaign: &CampaignRecord,
    evidence_package: &str,
    round: i64,
) -> Result<String, ManagerOpError> {
    let draft = campaign
        .spec_draft_path
        .as_deref()
        .zip(campaign.spec_draft_digest.as_deref())
        .map(|(path, digest)| {
            validate_spec_draft(&snapshot.consult.caller_directory, path, Some(digest))
                .map_err(ManagerOpError::corrupt)
        })
        .transpose()?
        .unwrap_or_else(|| ValidatedSpecDraft {
            path: String::new(),
            digest: String::new(),
            bytes: Vec::new(),
            sections: BTreeMap::new(),
            open_questions: Vec::new(),
            rounds_cap: None,
            integration_ref: None,
            root: None,
            includes: Vec::new(),
            evidence_excludes: Vec::new(),
            append_only_files: Vec::new(),
            read_only: Vec::new(),
            fence_units: None,
            validation_only: false,
            mint: SpecMintPolicy::Auto,
            slice_demand: Default::default(),
            deferral: None,
        });
    let inputs = SpecMemberRoundInputs::load(
        campaign,
        &snapshot.consult,
        &draft,
        round,
        &prefrontal_core_store::SpecSeatHistory::default(),
        &[],
        None,
    )?;
    Ok(inputs.full_prompt(campaign, evidence_package, round))
}

/// The campaign data a spec member prompt for one round is rendered from.
pub(crate) struct SpecMemberRoundInputs {
    /// The current specification document, with every accepted section merged in.
    document: SpecDocument,
    /// The specification document the preceding round showed its reviewers: the
    /// draft plus every section accepted before that round.
    prior_document: SpecDocument,
    rulings: Vec<SpecNormativeRuling>,
    carried: Option<(i64, Vec<SpecFinding>)>,
    regathered: BTreeMap<String, crate::spec::regather::SpecRegatherDisposition>,
    frozen_image_notes: Vec<String>,
}

impl SpecMemberRoundInputs {
    pub(crate) fn for_seating(
        service: &CampaignService,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        campaign: &CampaignRecord,
    ) -> Result<Self, ManagerOpError> {
        let reference = campaign
            .spec_draft_path
            .as_deref()
            .ok_or_else(|| ManagerOpError::corrupt("spec campaign has no draft path"))?;
        let digest = campaign
            .spec_draft_digest
            .as_deref()
            .ok_or_else(|| ManagerOpError::corrupt("spec campaign has no draft digest"))?;
        let draft = service.validated_spec_draft_snapshot(
            ports,
            &consult.consult_id,
            &consult.caller_directory,
            reference,
            Some(digest),
            false,
        )?;
        let store = ports.store();
        let history = store
            .spec_seat_history(&campaign.campaign_id, consult.round)
            .map_err(ManagerOpError::store)?;
        let decisions = store
            .list_spec_decisions(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        let regather = store
            .get_spec_evidence_regather(&campaign.campaign_id, consult.round - 1)
            .map_err(ManagerOpError::store)?;
        Self::load(
            campaign,
            consult,
            &draft,
            consult.round,
            &history,
            &decisions,
            regather.as_ref(),
        )
    }

    fn load(
        campaign: &CampaignRecord,
        consult: &ConsultRecord,
        draft: &ValidatedSpecDraft,
        round: i64,
        history: &prefrontal_core_store::SpecSeatHistory,
        decisions: &[SpecDecisionRecord],
        regather: Option<&prefrontal_core_store::SpecEvidenceRegatherRecord>,
    ) -> Result<Self, ManagerOpError> {
        let document = stored_spec_document(campaign)?;
        let rulings = campaign_normative_rulings(campaign, decisions)?;
        let mut prior_document = spec_document_from_draft(draft);
        for sections in &history.earlier_accepted_sections {
            let accepted = serde_json::from_str(sections).map_err(|error| {
                ManagerOpError::corrupt(format!("spec accepted sections: {error}"))
            })?;
            prior_document = prior_document.accrete(&accepted);
        }
        let carried = history
            .previous_findings
            .as_ref()
            .map(|findings| {
                serde_json::from_str::<Vec<SpecFinding>>(findings)
                    .map(|findings| (round - 1, findings))
                    .map_err(|error| {
                        ManagerOpError::corrupt(format!("spec carried findings: {error}"))
                    })
            })
            .transpose()?;
        let regathered = crate::spec::regather::spec_regather_dispositions(
            regather.filter(|record| record.source_round == round - 1),
        );
        // The text package excludes image bytes. The evidence include records tell us
        // which pictures were frozen without reading their stored bodies.
        let frozen_image_notes = crate::consult::runtime::parse_evidence_includes(consult)?
            .into_iter()
            .filter(|record| record.image && record.is_frozen())
            .map(|record| {
                crate::consult::evidence_images::legacy_picture_note(&record.path, record.bytes)
            })
            .collect();
        Ok(Self {
            document,
            prior_document,
            rulings,
            carried,
            regathered,
            frozen_image_notes,
        })
    }

    pub(crate) fn full_prompt(
        &self,
        campaign: &CampaignRecord,
        evidence_package: &str,
        round: i64,
    ) -> String {
        caller_context_prompt(
            campaign.panel_context.as_deref(),
            render_spec_member_package_with_ledger(
                &self.document,
                self.carried.is_some().then_some(&self.prior_document),
                &self.rulings,
                &self.note_frozen_images(evidence_package, ""),
                self.carried(),
                &self.regathered,
                round,
                campaign.spec_round_cap,
            ),
        )
    }

    /// Append to this seat's prior prompt, with only the evidence gathered since it ran.
    pub(crate) fn appended_prompt(
        &self,
        previous_prompt: &str,
        campaign: &CampaignRecord,
        evidence_increment: &str,
        round: i64,
    ) -> String {
        render_spec_member_appended_package(
            previous_prompt,
            &self.document,
            &self.prior_document,
            self.carried.is_some().then_some(&self.prior_document),
            &self.rulings,
            &self.note_frozen_images(evidence_increment, previous_prompt),
            self.carried(),
            &self.regathered,
            round,
            campaign.spec_round_cap,
        )
    }

    fn carried(&self) -> Option<(i64, &[SpecFinding])> {
        self.carried
            .as_ref()
            .map(|(round, findings)| (*round, findings.as_slice()))
    }

    fn note_frozen_images<'a>(
        &self,
        evidence: &'a str,
        previous: &str,
    ) -> std::borrow::Cow<'a, str> {
        let mut package = std::borrow::Cow::Borrowed(evidence);
        for note in &self.frozen_image_notes {
            // A continued prompt already carries notes from its previous round.
            // A campaign that started before notes existed needs them on its next turn.
            if previous.lines().any(|line| line == note.as_str()) {
                continue;
            }
            let package = package.to_mut();
            if !package.is_empty() {
                package.push_str("\n\n");
            }
            package.push_str(note);
        }
        package
    }
}

/// Split owner-provided ruling text at its numbered ruling labels. The prose before
/// the first label belongs with that first ruling: it can explain the authority or
/// conditions that make the numbered list binding.
pub fn numbered_owner_ruling_chunks(text: &str) -> Vec<(String, String)> {
    let mut leading = super::refire::leading_owner_ruling_markers(text)
        .into_iter()
        .peekable();
    let mut markers = Vec::new();
    let mut offset = 0;
    let mut fenced = false;
    let mut after_intro = false;
    let mut list_indent = None;
    for line in text.split_inclusive('\n') {
        let start = offset;
        offset += line.len();
        let content = line.trim_start();
        if content.starts_with("```") {
            fenced = !fenced;
            after_intro = false;
        }
        if fenced || content.is_empty() {
            continue;
        }
        if super::refire::owner_ruling_list_intro(line) {
            after_intro = true;
            list_indent = None;
            continue;
        }
        let number = leading
            .next_if(|(position, _)| *position == start)
            .map(|(_, number)| number)
            .or_else(|| super::refire::explicit_owner_ruling_number(line))
            .or_else(|| {
                // A later Markdown list needs a ruling introduction. Nested
                // items under that list are part of their parent ruling's body.
                let number = super::refire::markdown_ruling_number(content)?;
                let indent = line.len() - content.len();
                if after_intro {
                    list_indent = Some(indent);
                }
                (list_indent == Some(indent)).then_some(number)
            });
        after_intro = false;
        if let Some(number) = number {
            markers.push((start, number));
        }
    }
    if markers.is_empty() {
        return vec![("owner-ruling".to_string(), text.trim().to_string())];
    }
    markers.push((text.len(), ""));
    markers
        .windows(2)
        .enumerate()
        .map(|(index, window)| {
            let (start, number) = &window[0];
            let end = window[1].0;
            let chunk_start = if index == 0 { 0 } else { *start };
            (
                format!("ruling-{number}"),
                text[chunk_start..end].trim().to_string(),
            )
        })
        .collect()
}

pub fn campaign_normative_rulings(
    campaign: &CampaignRecord,
    decisions: &[SpecDecisionRecord],
) -> Result<Vec<SpecNormativeRuling>, ManagerOpError> {
    let clarifications: Vec<Value> = serde_json::from_str(&campaign.clarifications_json)
        .map_err(|error| ManagerOpError::corrupt(format!("spec clarifications: {error}")))?;
    let mut rulings = clarifications
        .iter()
        .enumerate()
        .filter(|(_, clarification)| clarification["kind"] == "answer")
        .map(|(index, clarification)| {
            let field = |name: &str| {
                clarification[name]
                    .as_str()
                    .filter(|value| !value.trim().is_empty())
                    .map(ToOwned::to_owned)
                    .ok_or_else(|| {
                        ManagerOpError::corrupt(format!(
                            "spec clarification answer {index} has no non-empty {name}"
                        ))
                    })
            };
            Ok(SpecNormativeRuling {
                id: field("ask_id")?,
                question: field("question")?,
                answer: field("answer")?,
                round_index: None,
                recorded_at_ms: None,
                cited_sections: None,
            })
        })
        .collect::<Result<Vec<_>, ManagerOpError>>()?;
    let answer_time_rulings = answer_time_ruling_bodies(decisions);
    for decision in decisions {
        let (text, projection) = if let Some(text) = inline_rulings_from_park_answer(decision) {
            if answer_time_rulings.contains(text.trim()) {
                continue;
            }
            (text, false)
        } else if is_answer_time_ruling_projection(decision) {
            (decision.payload_text.trim().to_string(), true)
        } else {
            continue;
        };
        let guidance = projection && is_owner_guidance_ruling(decision);
        let question = if guidance {
            format!(
                "Owner guidance given with the round {} answer to continue",
                decision.round_index
            )
        } else {
            String::new()
        };
        let persisted_citations = serde_json::from_str::<BTreeSet<String>>(
            &decision.section_citations_json,
        )
        .map_err(|error| {
            ManagerOpError::corrupt(format!(
                "spec owner ruling citations for round {}: {error}",
                decision.round_index
            ))
        })?;
        let chunks = if guidance {
            vec![("owner-ruling".to_string(), text)]
        } else {
            numbered_owner_ruling_chunks(&text)
        };
        for (suffix, answer) in chunks {
            let mut ruling = SpecNormativeRuling {
                id: if projection && suffix == "owner-ruling" {
                    answer_time_ruling_id(decision)
                } else {
                    format!("owner-r{}-s{}-{suffix}", decision.round_index, decision.seq)
                },
                question: question.clone(),
                answer,
                round_index: Some(decision.round_index),
                recorded_at_ms: Some(decision.created_at_ms),
                cited_sections: None,
            };
            ruling.cited_sections = Some(normative_ruling_cited_sections(
                &ruling,
                persisted_citations.iter().map(String::as_str),
            ));
            rulings.push(ruling);
        }
    }
    Ok(rulings)
}

pub fn spec_unapplied_ruling_citations(
    rulings: &[SpecNormativeRuling],
    sections: &BTreeMap<String, String>,
    rounds: &[SpecRoundRecord],
    current_revised_sections: &BTreeSet<String>,
) -> (
    Vec<SpecRulingSectionCitation>,
    Vec<SpecRulingSectionCitation>,
) {
    let assessment = assess_normative_ruling_citations(rulings, sections);
    let unapplied = assessment
        .actionable
        .into_iter()
        .filter(|citation| {
            let Some(recorded_at_ms) = rulings
                .iter()
                .find(|ruling| ruling.id == citation.ruling_id)
                .and_then(|ruling| ruling.recorded_at_ms)
            else {
                return true;
            };
            let revised_now = current_revised_sections
                .iter()
                .any(|section| section.eq_ignore_ascii_case(&citation.section));
            let revised_later = rounds.iter().any(|round| {
                round.created_at > recorded_at_ms
                    && serde_json::from_str::<BTreeMap<String, String>>(
                        &round.accepted_sections_json,
                    )
                    .ok()
                    .is_some_and(|sections| {
                        sections
                            .keys()
                            .any(|section| section.eq_ignore_ascii_case(&citation.section))
                    })
            });
            !revised_now && !revised_later
        })
        .collect();
    (unapplied, assessment.suspect)
}

pub fn spec_unapplied_ruling_ticketed_sections(
    rulings: &[SpecNormativeRuling],
    sections: &BTreeMap<String, String>,
    rounds: &[SpecRoundRecord],
) -> BTreeSet<String> {
    spec_unapplied_ruling_citations(rulings, sections, rounds, &BTreeSet::new())
        .0
        .into_iter()
        .map(|citation| citation.section)
        .collect()
}

pub fn spec_ruling_reconciliation_report(
    rulings: &[SpecNormativeRuling],
    sections: &BTreeMap<String, String>,
    rounds: &[SpecRoundRecord],
    current_revised_sections: &BTreeSet<String>,
) -> String {
    let (unapplied, suspect_citations) =
        spec_unapplied_ruling_citations(rulings, sections, rounds, current_revised_sections);
    let unrevised = unapplied
        .iter()
        .filter(|citation| citation.round_index.is_some())
        .map(|citation| {
            format!(
                "- {} (ruling round {}) — {}",
                citation.ruling_id,
                citation.round_index.unwrap_or_default(),
                citation.section
            )
        })
        .collect::<Vec<_>>();
    let suspect = suspect_citations
        .iter()
        .filter(|citation| citation.round_index.is_some())
        .map(|citation| {
            format!(
                "- {} (ruling round {}) — {}",
                citation.ruling_id,
                citation.round_index.unwrap_or_default(),
                citation.section
            )
        })
        .collect::<Vec<_>>();
    format!(
        "## Rulings recorded but their cited sections unrevised since the ruling round\n\n{}\n\n## Suspect ruling citations (unactioned)\n\n{}",
        if unrevised.is_empty() {
            "None.".to_string()
        } else {
            unrevised.join("\n")
        },
        if suspect.is_empty() {
            "None.".to_string()
        } else {
            suspect.join("\n")
        }
    )
}

/// Id suffix of an owner-guidance ruling; see `answer_time_ruling_id`.
pub const OWNER_GUIDANCE_RULING_ID_SUFFIX: &str = "-guidance";

/// Owner-guidance rulings the merge of `round` must apply: the ones written with
/// the owner's answer at the end of the previous round.
pub fn pending_owner_guidance_rulings(
    rulings: &[SpecNormativeRuling],
    round: i64,
) -> Vec<&SpecNormativeRuling> {
    let mut pending = rulings
        .iter()
        .filter(|ruling| {
            ruling.id.ends_with(OWNER_GUIDANCE_RULING_ID_SUFFIX)
                && ruling.round_index == Some(round - 1)
        })
        .collect::<Vec<_>>();
    pending.sort_by(|left, right| left.id.cmp(&right.id));
    pending
}

/// The merge instruction for owner guidance written with the previous round's
/// answer. The ruling text itself is in the NORMATIVE RULINGS table; this block
/// names which of those rulings the merge must fold now and report on.
pub fn spec_owner_guidance_prompt_block(pending: &[&SpecNormativeRuling]) -> String {
    if pending.is_empty() {
        return String::new();
    }
    let ids = pending
        .iter()
        .map(|ruling| format!("- {}", ruling.id))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "\n\nOWNER GUIDANCE THIS ROUND\nThe campaign owner wrote the rulings listed below with their answer to continue. They are normative rulings with the same authority as every ruling in the table above: fold each one into the specification in this merge. A ruling that names an existing section reopens it; a ruling that names none goes into a new section or into a section this round already reopens. For every id below, return a ruling_dispositions entry with ruling set to that id and disposition set to \"applied: <which sections now carry it>\" or \"not applied: <why it cannot be folded this round>\". The round report shows each disposition to the owner.\n{ids}"
    )
}

/// What one round's merge did with one owner-guidance ruling. Stored in the
/// round's validation record and rendered into the owner-loop round report and
/// the campaign report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerGuidanceDisposition {
    ruling_id: String,
    answer_round: i64,
    guidance: String,
    /// `applied`, `superseded`, `not_applied`, `unclear` (the merge said something else), or
    /// `no_disposition` (the merge said nothing about this ruling).
    pub status: String,
    detail: String,
    revised_sections: Vec<String>,
}

pub const OWNER_GUIDANCE_VALIDATION_KEY: &str = "owner_guidance";

pub fn owner_guidance_dispositions(
    rulings: &[SpecNormativeRuling],
    round: i64,
    reply: &SpecAggregatorReply,
) -> Vec<OwnerGuidanceDisposition> {
    pending_owner_guidance_rulings(rulings, round)
        .into_iter()
        .map(|ruling| {
            let reported = reply
                .ruling_dispositions
                .get(&ruling.id)
                .or_else(|| {
                    reply
                        .ruling_dispositions
                        .iter()
                        .find(|(id, _)| id.trim().eq_ignore_ascii_case(&ruling.id))
                        .map(|(_, text)| text)
                })
                .map(ToString::to_string)
                .filter(|text| !text.is_empty());
            let status = match reported.as_deref().map(str::to_ascii_lowercase) {
                None => "no_disposition",
                Some(text) if text.starts_with("not applied") => "not_applied",
                Some(text) if text.starts_with("applied") => "applied",
                Some(text) if text.starts_with("superseded by ") => "superseded",
                Some(_) => "unclear",
            };
            OwnerGuidanceDisposition {
                ruling_id: ruling.id.clone(),
                answer_round: ruling.round_index.unwrap_or(round - 1),
                guidance: ruling.answer.trim().to_string(),
                status: status.to_string(),
                detail: reported.unwrap_or_default(),
                revised_sections: reply.revised_sections.clone(),
            }
        })
        .collect()
}

pub fn owner_guidance_from_validation(validation_json: &str) -> Vec<OwnerGuidanceDisposition> {
    serde_json::from_str::<Value>(validation_json)
        .ok()
        .and_then(|validation| validation.get(OWNER_GUIDANCE_VALIDATION_KEY).cloned())
        .and_then(|entries| serde_json::from_value(entries).ok())
        .unwrap_or_default()
}

pub fn render_owner_guidance_disposition(entry: &OwnerGuidanceDisposition) -> String {
    let outcome = match entry.status.as_str() {
        "applied" => format!("APPLIED - {}", entry.detail),
        "not_applied" => format!("NOT APPLIED - {}", entry.detail),
        "unclear" => format!("UNCLEAR DISPOSITION - {}", entry.detail),
        _ => format!(
            "NO DISPOSITION - the merge did not say what it did with this ruling. Sections revised this round: {}.",
            if entry.revised_sections.is_empty() {
                "none".to_string()
            } else {
                entry.revised_sections.join(", ")
            }
        ),
    };
    format!(
        "- {} (from the round {} owner answer): {outcome}\n  Guidance: {}",
        entry.ruling_id,
        entry.answer_round,
        entry.guidance.replace('\n', " "),
    )
}

/// The round report section listing every owner-guidance ruling this round's
/// merge was handed and what it did with each. Empty when there was none.
pub fn render_owner_guidance_report(entries: &[OwnerGuidanceDisposition]) -> String {
    if entries.is_empty() {
        return String::new();
    }
    format!(
        "## Owner guidance applied this round\n\n{}",
        entries
            .iter()
            .map(render_owner_guidance_disposition)
            .collect::<Vec<_>>()
            .join("\n")
    )
}

/// Render the durable rulings in the aggregator's stable prefix. A ruling is still
/// shown when its prose names no known section, but only recognized citations become
/// append-guard tickets so an unscoped answer cannot reopen the whole document.
pub fn spec_normative_rulings_prompt_block(
    rulings: &[SpecNormativeRuling],
    sections: &BTreeMap<String, String>,
    active_tickets: &BTreeSet<String>,
) -> String {
    if rulings.is_empty() {
        return String::new();
    }
    // Persisted ruling ids are the ordering identity. Store iteration order and
    // record timestamps must not perturb a cacheable prompt block.
    let mut ordered = rulings.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| left.id.cmp(&right.id));
    let ticket_index = ordered
        .iter()
        .map(|ruling| {
            let assessment =
                assess_normative_ruling_citations(std::slice::from_ref(*ruling), sections);
            json!({
                "ruling_id": ruling.id,
                "affected_sections": assessment
                    .ticketed_sections
                    .intersection(active_tickets)
                    .cloned()
                    .collect::<Vec<_>>(),
                "suspect_sections": assessment
                    .suspect
                    .into_iter()
                    .map(|citation| citation.section)
                    .collect::<Vec<_>>(),
            })
        })
        .collect::<Vec<_>>();
    let rows = ordered
        .into_iter()
        .map(|ruling| {
            let assessment =
                assess_normative_ruling_citations(std::slice::from_ref(ruling), sections);
            let affected_sections = assessment
                .ticketed_sections
                .intersection(active_tickets)
                .cloned()
                .collect::<Vec<_>>()
                .join(", ");
            let suspect_sections = assessment
                .suspect
                .into_iter()
                .map(|citation| citation.section)
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "| {} | {} | {} | {} | {} | {} |",
                spec_member_table_cell(&ruling.id),
                ruling
                    .round_index
                    .map(|round| round.to_string())
                    .unwrap_or_default(),
                spec_member_table_cell(&ruling.question),
                spec_member_table_cell(&ruling.answer),
                spec_member_table_cell(&affected_sections),
                spec_member_table_cell(&suspect_sections),
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "\n\nNORMATIVE RULINGS\nEvery ruling below governs the folded specification. For each ruling with affected sections, revise every named section to conform or record that section in unrevised_sections with a concise reason. Suspect sections are unactioned because the ruling and cited prose share no subject vocabulary; never revise them without corrected authority. An empty affected-sections cell opens no section.\n| id | round | question | ruling | affected sections | suspect sections |\n|---|---:|---|---|---|---|\n{rows}\n\nRULING TICKET INDEX\n{}",
        serde_json::to_string_pretty(&ticket_index)
            .unwrap_or_else(|_| Value::Array(ticket_index).to_string())
    )
}

/// Sections this round's member findings indict, read from the same typed
/// replies the validation path uses so the prompt and the ledger cannot disagree
/// about what was under indictment. Delegates the citation-resolution rule to
/// `blocking_ticketed_sections`, which is the single definition of "ticketed",
/// and resolves against `known_sections` (the document's own names) because a
/// finding's `section` is a free-prose citation, not a section key.
pub fn spec_indicted_sections(member_replies: &[Value], known_sections: &[String]) -> Vec<String> {
    let findings: Vec<SpecFinding> = member_replies
        .iter()
        .filter_map(|entry| serde_json::from_value::<SpecMemberReply>(entry["reply"].clone()).ok())
        .flat_map(|member| member.findings)
        .collect();
    blocking_ticketed_sections(&findings, known_sections.iter().map(String::as_str))
        .into_iter()
        .collect()
}

pub fn spec_indicted_unrevised_sections(
    findings: &[SpecFinding],
    ruling_tickets: &BTreeSet<String>,
    reply: &SpecAggregatorReply,
    known_sections: &[String],
) -> BTreeSet<String> {
    let mut indicted =
        blocking_ticketed_sections(findings, known_sections.iter().map(String::as_str));
    indicted.extend(ruling_tickets.iter().cloned());
    indicted
        .into_iter()
        .filter(|section| {
            !reply
                .revised_sections
                .iter()
                .any(|revised| revised.trim().eq_ignore_ascii_case(section))
                && !reply
                    .unrevised_sections
                    .keys()
                    .any(|refused| refused.trim().eq_ignore_ascii_case(section))
        })
        .collect()
}

pub fn spec_shrink_suppressions(validation: &Value) -> Option<Vec<SpecShrinkSuppression>> {
    validation
        .get("shrink_suppressed")?
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| serde_json::from_value(entry.clone()).ok())
                .collect()
        })
}

pub fn spec_shrink_percent(refusal: &SpecShrinkSuppression) -> u128 {
    if refusal.old_len == 0 {
        return 0;
    }
    let removed = refusal.old_len.saturating_sub(refusal.new_len) as u128;
    (removed * 100 + refusal.old_len as u128 / 2) / refusal.old_len as u128
}

pub fn spec_shrink_recovery_prompt(previous_round: Option<&SpecRoundRecord>) -> String {
    let Some(validation) =
        previous_round.and_then(|round| serde_json::from_str::<Value>(&round.validation_json).ok())
    else {
        return String::new();
    };
    let Some(refusals) = spec_shrink_suppressions(&validation) else {
        return String::new();
    };
    if refusals.is_empty() {
        return String::new();
    }

    let action = "RESTATE THE SECTION IN FULL, or if the cut is deliberate, restate the full remaining text (a deliberate cut is a full restatement that is shorter - never a reference to what is kept).";
    let lines = refusals
        .iter()
        .map(|refusal| {
            let cause = match refusal.reason.as_str() {
                "shrink" => format!("shrank the section {}%", spec_shrink_percent(refusal)),
                "reference_marker" => "read as a delta-by-reference".to_string(),
                reason => format!("was marked {reason}"),
            };
            format!(
                "- {}: your replacement was refused because it {cause}; {action}",
                refusal.section
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("\n\nPREVIOUS ROUND DESTRUCTIVE REPLACEMENTS REFUSED\n{lines}")
}

/// Show the aggregator the mechanical rejection of its previous candidate slice
/// plan. The module files that rejection as a blocking finding after the merge,
/// so without this block the aggregator never learns of it and cannot clear it.
///
/// A fence overlap is cleared by declaring a shared path or ordering every owner
/// through explicit dependencies, with an integration ref in either case. The
/// campaign's pin, not the folded section text, determines which remedy works.
pub fn spec_slice_plan_rejection_recovery_prompt(
    previous_round: Option<&SpecRoundRecord>,
    integration_ref: Option<&str>,
    fence_units: usize,
) -> String {
    let Some(validation) =
        previous_round.and_then(|round| serde_json::from_str::<Value>(&round.validation_json).ok())
    else {
        return String::new();
    };
    if validation.get("valid").and_then(Value::as_bool) != Some(false)
        || validation.get("slice_plan").is_none_or(Value::is_null)
    {
        return String::new();
    }
    let strings = |key: &str| {
        validation
            .get(key)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    let mut lines = strings("rejection_reasons")
        .into_iter()
        .map(|reason| format!("- {reason}"))
        .collect::<Vec<_>>();
    let overlap = strings("fence_overlap_files");
    if !overlap.is_empty() {
        lines.push(format!(
            "- fence overlap (one fence string owned by more than one slice): {}",
            overlap.join(", ")
        ));
    }
    if lines.is_empty() {
        return String::new();
    }
    format!(
        "\n\nPREVIOUS ROUND SLICE PLAN REJECTED\nMechanical validation rejected your previous candidate slice_plan and filed a blocking scope_honesty finding on slice_plan. It clears when the candidate slice_plan you return this round validates:\n{}\n{}",
        lines.join("\n"),
        spec_slice_plan_execution_and_composition_prompt(integration_ref, fence_units),
    )
}

pub const OWNER_LOOP_ASK_EXPIRY_MS: i64 = 24 * 60 * 60 * 1000;
/// How long a park the owner has answered waits for the owner's refire before
/// the campaign ends. A refire promotes over a parked source, and owners
/// usually refire within minutes of answering.
pub const OWNER_PARK_REFIRE_GRACE_MS: i64 = 24 * 60 * 60 * 1000;
pub const OWNER_CONTINUE_GRANT_EXHAUSTED: &str = "owner_continue_grant_exhausted";

/// The campaign's round cap under the owner loop. The cap used to force a final
/// pass only on the legacy (owner-loop-off) path; with the owner loop on, an
/// aggregator that answered CONTINUE every round must not run past it. The cap
/// is the boundary that hands the decision to the owner, and an owner continue
/// grant is the only thing that carries a campaign past it.
pub const SPEC_ROUND_CAP_REACHED: &str = "spec_round_cap_reached";
pub const ASSESSMENT_REFUSAL_AFTER_REASK: &str = "assessment_refusal_after_reask";
pub const MODULE_OVERRIDE_TRIGGER_FIELD: &str = "module_override_trigger";

pub fn attempt_budget_unmeetable(attempt: &LlmAttemptRecord) -> bool {
    attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|error| {
            error.get("code").and_then(Value::as_str) == Some("package_budget_unmeetable")
                && error.get("disposition").and_then(Value::as_str)
                    == Some("valid_output_budget_rejected")
        })
}

pub fn attempt_flag(attempt: &LlmAttemptRecord, key: &str) -> bool {
    attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.get(key).and_then(Value::as_bool))
        .unwrap_or(false)
}

/// Whether a failed panel seat earns a second attempt this round.
///
/// Retry a transient connection failure, a runner interruption, or a reply that
/// failed decoding. A deterministic refusal goes to reseating or drops the seat.
pub fn spec_member_failure_is_retryable(error_json: Option<&str>) -> bool {
    let Some(error) = error_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok()) else {
        return false;
    };
    let code = error
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if code == "output_exhausted_without_answer" {
        return error["recovery"]["action"] == "reasoning_step_down";
    }
    if matches!(
        code,
        "member_reply_schema" | "member_reply_invalid" | "member_reply_unparseable"
    ) || prefrontal_base::worker_liveness::is_interrupted_run_code(code)
    {
        return true;
    }
    let source = error
        .get("provider")
        .filter(|provider| provider.is_object())
        .unwrap_or(&error);
    let field = |key: &str| source.get(key).and_then(Value::as_str).unwrap_or_default();
    code == "transport"
        || field("code") == "transport"
        || prefrontal_core::manager::error_classifier::is_transient_connection_error(
            if field("provider_code").is_empty() {
                field("name")
            } else {
                field("provider_code")
            },
            field("message"),
        )
}

pub fn leaf_slot_attempt<'a>(attempts: &[&'a LlmAttemptRecord]) -> Option<&'a LlmAttemptRecord> {
    let replaced = attempts
        .iter()
        .filter_map(|attempt| attempt_replaces_subject(attempt))
        .collect::<BTreeSet<_>>();
    attempts
        .iter()
        .copied()
        .filter(|attempt| !replaced.contains(&attempt.subject_key))
        .max_by_key(|attempt| attempt.attempt_n)
}

/// The seat subject this attempt took over, if any. An attempt that names its own
/// subject replaced nothing: routing kept the same member, so the attempt is still
/// that seat's current attempt. Counting it as replaced hid a replied seat from
/// `leaf_slot_attempt`, and the fanout drive re-prepared the seat on every pass.
pub fn attempt_replaces_subject(attempt: &LlmAttemptRecord) -> Option<String> {
    attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|metadata| {
            metadata
                .get("replaces_subject")?
                .as_str()
                .map(str::to_owned)
        })
        .filter(|replaced| *replaced != attempt.subject_key)
}
