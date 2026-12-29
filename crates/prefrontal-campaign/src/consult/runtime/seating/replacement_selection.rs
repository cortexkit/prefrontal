use super::*;

impl CampaignService {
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
        if super::super::spend_recovery::cost(consult, now_ms()).is_some() {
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
        let cost =
            super::super::spend_recovery::cost(&snapshot.consult, ports.recovery_clock().now_ms());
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
                        member.prompt_params[super::super::spend_recovery::RESTRICTED_SEAT] =
                            json!(true);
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
}
