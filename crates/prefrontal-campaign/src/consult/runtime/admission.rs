//! Consult admission.

use super::*;
use prefrontal_core::campaign::SpecRefireParkAsk;
use prefrontal_core_store::ConsultListRecord;
use std::borrow::Cow;

fn spec_aggregator_credit_park_ask(
    ports: &dyn CampaignPorts,
    campaign_id: &str,
    phase: CampaignPhase,
) -> Result<Option<AskRequest>, ManagerOpError> {
    let park = SpecRefireParkAsk::AggregatorCredit;
    let ask_id = park.request_id(campaign_id);
    if !park.parks(phase, &ask_id, campaign_id) {
        return Ok(None);
    }
    AskStore::get(ports.store().as_ref(), &ask_id)
        .map(|ask| ask.filter(|ask| ask.canceled_at.is_none()))
        .map_err(|error| ManagerOpError::store(error.to_string()))
}

impl CampaignService {
    pub fn consult_reports_admissions(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
    ) -> bool {
        self.consult_reports_admissions_with_context(ports, attempt, None)
    }

    pub(super) fn consult_reports_admissions_with_context(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        parsed: Option<&Value>,
    ) -> bool {
        // A continuation can change the admission holder after the caller reads
        // the attempt. Reuse its parse only if the stored context still matches.
        let stored = ports
            .store()
            .get_llm_attempt_lean(&attempt.attempt_id)
            .ok()
            .flatten();
        let fresh = stored.as_ref().unwrap_or(attempt);
        let decoded;
        let context = match parsed {
            Some(parsed) if fresh.registry_context_json == attempt.registry_context_json => parsed,
            _ => {
                decoded = prefrontal_base::routing_cooldown::decode_routing_context(
                    fresh.registry_context_json.as_deref(),
                );
                &decoded
            }
        };
        let attempt = fresh;
        if let Some((_, marker)) = active_turn_in_context(&attempt.attempt_id, context) {
            return if marker["request"].is_null() {
                marker["admissionHolder"]["reportsAdmissions"]
                    .as_bool()
                    .unwrap_or(false)
            } else {
                serde_json::from_value::<prefrontal_base::llm_runner_consumer::AdmissionSend>(
                    marker["request"].clone(),
                )
                .ok()
                .is_some_and(|send| {
                    marker["sendId"] == send.recorded.send_id && send.reports_admissions()
                })
            };
        }
        let marker = &context["brocaSend"];
        if marker["sendId"] != attempt.send_id {
            return false;
        }
        marker["admissionHolder"]["reportsAdmissions"]
            .as_bool()
            .unwrap_or_else(|| {
                ports
                    .store()
                    .pending_attempt_broca_request(&attempt.session_id, &attempt.send_id)
                    .ok()
                    .flatten()
                    .and_then(|raw| {
                        serde_json::from_str::<prefrontal_base::llm_runner_consumer::AdmissionSend>(
                            &raw,
                        )
                        .ok()
                    })
                    .is_some_and(|send| {
                        send.recorded.send_id == attempt.send_id && send.reports_admissions()
                    })
            })
    }

    pub fn consult_worker_placement(
        attempt: &LlmAttemptRecord,
    ) -> prefrontal_core::manager::substrate::WorkerPlacement {
        attempt
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|context| serde_json::from_value(context["workerPlacement"].clone()).ok())
            .unwrap_or_default()
    }

    pub fn session_class_for_consult(
        kind: ConsultKind,
    ) -> prefrontal_base::llm_runner_consumer::BrocaSessionClass {
        match kind {
            ConsultKind::Spec => prefrontal_base::llm_runner_consumer::BrocaSessionClass::Spec,
            _ => prefrontal_base::llm_runner_consumer::BrocaSessionClass::Consult,
        }
    }

    pub fn consult_runtime_consult_list_query_seam(
        &self,
        ports: &dyn CampaignPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let (before, limit) = parse_page_params(&params, "consult")?;
        // The wire admits only operator apps and removes any caller filter.
        let caller_session = params
            .get("callerSession")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let (rows, has_more) = ports
            .store()
            .list_consult_page(before, limit, caller_session)
            .map_err(|error| ManagerOpError::store(error))?;
        let next_cursor = has_more
            .then(|| rows.last().map(|row| format!("consult:{}", row.ordinal)))
            .flatten();
        let consults = rows
            .iter()
            .map(|consult| {
                let mut row = render_consult_list_row(consult);
                if consult.kind == ConsultKind::Spec {
                    row["validationOnly"] = json!(ports
                        .store()
                        .get_spec_validation(&consult.consult_id)
                        .map_err(|error| ManagerOpError::store(error))?
                        .is_some_and(|marker| marker.validation_only));
                }
                if consult.phase.is_terminal() {
                    if let Some(path) = consult_notice_output_path(ports, &consult.consult_id)?
                        .or_else(|| {
                            consult_report_output_path(
                                &consult.caller_directory,
                                &consult.consult_id,
                            )
                        })
                    {
                        row["outputPath"] = json!(path);
                    }
                } else if consult.kind == ConsultKind::Spec {
                    self.consult_list_holding_fields(
                        ports,
                        &mut row,
                        &consult.consult_id,
                        consult.phase,
                        consult.round,
                    )?;
                }
                Ok(row)
            })
            .collect::<Result<Vec<_>, ManagerOpError>>()?;
        let mut reply = json!({ "consults": consults });
        if let Some(cursor) = next_cursor {
            reply["nextCursor"] = json!(cursor);
        }
        Ok(reply)
    }

    /// The reply the Athena list renders: every open consult, then the
    /// newest finished ones, as one `consults` array newest first, with
    /// `finishedTotal` counting every finished consult. Spec campaigns are left out
    /// (`work show` inspects them). Each row carries only what a list line prints,
    /// so nothing here decodes panels, plans or verdicts. This is separate from
    /// `athena.list_consults`, whose reply the apps read and which stays unchanged.
    pub fn consult_runtime_athena_list_glance(
        &self,
        ports: &dyn CampaignPorts,
        params: &Value,
    ) -> Result<Value, ManagerOpError> {
        let caller_session = params
            .get("callerSession")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let glance = ports
            .store()
            .list_consult_glance(athena_render::LIST_FINISHED_SHOWN, caller_session)
            .map_err(|error| ManagerOpError::store(error))?;
        let pending_asks = if glance.open.is_empty() {
            Vec::new()
        } else {
            ports
                .store()
                .list_pending_owner_loop_asks()
                .map_err(|error| ManagerOpError::store(error))?
        };
        let mut consults = Vec::with_capacity(glance.open.len() + glance.finished.len());
        for consult in &glance.open {
            let mut row = consult_glance_row(consult);
            // The newest pending owner ask raised by this consult, as the detail view picks it.
            if let Some(ask) = pending_asks.iter().rev().find(|ask| {
                ask.asker_session_id == consult.consult_id
                    || ask.task_id.as_deref() == Some(consult.consult_id.as_str())
            }) {
                row["pendingAskId"] = json!(ask.request_id);
            }
            consults.push(row);
        }
        for consult in &glance.finished {
            let mut row = consult_glance_row(consult);
            if let Some(path) = self.consult_output_path(ports, &consult.consult_id)? {
                row["outputPath"] = json!(path);
            }
            consults.push(row);
        }
        Ok(json!({ "consults": consults, "finishedTotal": glance.finished_total }))
    }

    pub fn work_list_campaigns_in_review(
        &self,
        ports: &dyn CampaignPorts,
        agent_id: &str,
    ) -> Result<Option<Value>, ManagerOpError> {
        const ROW_LIMIT: usize = 20;
        // This is a safety bound on open candidates, not the displayed page size.
        const CANDIDATE_LIMIT: usize = 100;
        let store = ports.store();
        let candidates = store
            .campaign_review_candidates(agent_id, CANDIDATE_LIMIT)
            .map_err(ManagerOpError::store)?;
        let mut has_more = candidates.len() == CANDIDATE_LIMIT;
        let mut rows = Vec::new();
        for candidate in candidates {
            let mut holding = json!({});
            self.consult_list_holding_fields(
                ports,
                &mut holding,
                &candidate.id,
                candidate.phase,
                candidate.round,
            )?;
            let state = match (holding.get("holdingPhase"), candidate.phase) {
                (Some(_), _) => "waiting for you",
                (None, _) if candidate.review_model_wait => "in review",
                (None, LifecyclePhase::Mint | LifecyclePhase::Dispatch | LifecyclePhase::Close) => {
                    continue;
                }
                (
                    None,
                    LifecyclePhase::Classify
                    | LifecyclePhase::Gather
                    | LifecyclePhase::Clarify
                    | LifecyclePhase::SpecRoundsPending,
                ) => "gathering evidence",
                (None, _) => "in review",
            };
            if rows.len() == ROW_LIMIT {
                has_more = true;
                break;
            }
            let title = store
                .get_spec_draft_snapshot(&candidate.id)
                .map_err(ManagerOpError::store)?
                .and_then(|draft| {
                    prefrontal_base::work_title::draft_title(&String::from_utf8_lossy(
                        &draft.draft_bytes,
                    ))
                })
                .unwrap_or_else(|| "untitled campaign".into());
            let mut row = json!({
                "id": candidate.id,
                "title": title,
                "startedAt": candidate.started_at,
                "state": state,
            });
            if let Some(waits_for) = holding.get("waitsFor") {
                row["waitsFor"] = waits_for.clone();
            } else if candidate.review_model_wait {
                row["waitsFor"] = json!(format!(
                    "Spec campaign {} is waiting for a free model.",
                    candidate.id
                ));
            }
            rows.push(row);
        }
        Ok((!rows.is_empty()).then(|| json!({"rows": rows, "hasMore": has_more})))
    }

    /// Adds a held campaign's holding state to its list row. A campaign parked at an
    /// owner escalation stays at engine phase `fanout` with the next round pre-seated,
    /// so the bare consult phase reads as a round in flight; the list must instead say
    /// it is parked, with the same phase and round the single-consult view presents
    /// (`holdingPhase`/`holdingRound`), and keep the engine phase as a secondary fact.
    fn consult_list_holding_fields(
        &self,
        ports: &dyn CampaignPorts,
        row: &mut Value,
        id: &str,
        phase: LifecyclePhase,
        round: i64,
    ) -> Result<(), ManagerOpError> {
        let Some(campaign) = ports
            .store()
            .get_campaign(id)
            .map_err(ManagerOpError::from)?
        else {
            return Ok(());
        };
        if let Some(ask) = spec_aggregator_credit_park_ask(ports, id, campaign.phase)? {
            row["holdingPhase"] = json!("aggregator_credit_parked");
            row["holdingReason"] = json!(PINNED_ROUTE_ACCOUNT_REFUSED);
            row["holdingRound"] = json!(round);
            row["enginePhase"] = json!(phase.token());
            row["engineRound"] = json!(round);
            row["waitsFor"] = json!(ask.question);
            return Ok(());
        }
        if let Some(wait) =
            spec_owner_mint_wait(ports.store().as_ref(), id).map_err(ManagerOpError::store)?
        {
            row["holdingPhase"] = json!(wait.phase);
            row["holdingReason"] = json!(wait.phase);
            row["holdingRound"] = json!(campaign.spec_rounds_used);
            row["enginePhase"] = json!(phase.token());
            row["engineRound"] = json!(round);
            row["waitsFor"] = json!(wait.line);
            return Ok(());
        }
        if !campaign.phase.is_terminal()
            && AskStore::get(
                ports.store().as_ref(),
                &spec_ruling_application_park_ask_id(id),
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some_and(|ask| ask.canceled_at.is_none())
        {
            row["holdingPhase"] = json!("ruling_application_parked");
            row["holdingReason"] = json!("ruling_application_failed");
            row["holdingRound"] = json!(round);
            row["enginePhase"] = json!(phase.token());
            row["engineRound"] = json!(round);
            return Ok(());
        }
        let Some(reason) = campaign.holding_reason else {
            return Ok(());
        };
        row["holdingReason"] = json!(reason.token());
        // Parked means `CampaignRecord::is_escalation_parked`, the same check the
        // detail view and refire admission apply, so the list never disagrees with them.
        if campaign.is_escalation_parked() {
            let held_round = ports
                .store()
                .list_spec_rounds(id)
                .map_err(ManagerOpError::store)?
                .last()
                .map(|round| round.round)
                .unwrap_or(round);
            row["holdingPhase"] = json!(SpecHoldingReason::EscalationParked.token());
            row["holdingRound"] = json!(held_round);
            row["enginePhase"] = json!(phase.token());
            row["engineRound"] = json!(round);
            if let Some(wait) = crate::campaign_waits::owner_park_wait(ports.store(), &campaign)
                .map_err(ManagerOpError::store)?
            {
                row["waitsFor"] = json!(wait.line(id));
            }
        }
        Ok(())
    }

    pub fn consult_runtime_consult_get_query_seam(
        &self,
        ports: &dyn CampaignPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let consult_id = req_str(&params, "consultId")?;
        let snapshot = ports
            .store()
            .get_consult_snapshot(&consult_id)
            .map_err(|error| ManagerOpError::store(error))?
            .ok_or_else(|| {
                ManagerOpError::invalid(format!("consult {consult_id} was not found"))
            })?;
        let ordinal = ports
            .store()
            .consult_ordinal(&consult_id)
            .map_err(|error| ManagerOpError::store(error))?
            .ok_or_else(|| ManagerOpError::corrupt("consult row has no ordinal"))?;
        let panels = ports
            .store()
            .list_panel_rounds(&consult_id)
            .map_err(|error| ManagerOpError::store(error))?;
        let panel_json = panels.last().map(|panel| panel.panel_json.clone());
        let round_zero = panels.iter().find(|panel| panel.round == 0);
        let round_zero_panel_json = round_zero.map(|panel| panel.panel_json.clone());
        let round_zero_shortfall_json = round_zero.and_then(|panel| panel.shortfall_json.clone());
        let evidence = ports
            .store()
            .list_consult_evidence(&consult_id, None)
            .map_err(|error| ManagerOpError::store(error))?;
        let notify_status = ports
            .store()
            .consult_notify_status(&consult_id)
            .map_err(|error| ManagerOpError::store(error))?;

        let observation = prefrontal_core_store::ConsultObservationRecord {
            ordinal,
            consult: snapshot.consult.clone(),
            panel_json,
            panel_shortfall_json: panels.last().and_then(|panel| panel.shortfall_json.clone()),
            round_zero_panel_json,
            round_zero_shortfall_json,
            plan_view: snapshot.plan_view.clone(),
            synthesis_json: snapshot
                .synthesis_result
                .as_ref()
                .map(|result| result.result_json.clone()),
            synthesis_mechanical: snapshot
                .synthesis_result
                .as_ref()
                .map(|result| result.mechanical),
            evidence_count: evidence.len() as i64,
            verdict_count: snapshot.member_verdicts.len() as i64,
        };
        let mut reply = consult_list_row(&observation)?;
        let requested_plan_is_default = snapshot
            .plan_view
            .as_ref()
            .is_some_and(|view| view.classifier_default_applied());
        let requested = requested_plan(&snapshot)
            .ok()
            .and_then(|plan| serde_json::to_value(plan).ok())
            .map(wire_plan_value)
            .unwrap_or(Value::Null);
        let executed = executed_plan(&snapshot)
            .ok()
            .and_then(|plan| serde_json::to_value(plan).ok())
            .map(wire_plan_value)
            .unwrap_or(Value::Null);
        let clamps = snapshot
            .plan_view
            .as_ref()
            .map(|view| json!(view.clamps()))
            .unwrap_or_else(|| json!([]));
        let attempts = snapshot
            .attempts
            .iter()
            .map(|attempt| {
                consult_attempt_row(
                    attempt,
                    &consult_attempt_session_bind(attempt, &snapshot.consult.caller_directory)
                        .to_string_lossy(),
                )
            })
            .collect::<Vec<_>>();
        let mut unit_kinds = serde_json::Map::new();
        for unit in &evidence {
            let count = unit_kinds
                .get(&unit.kind)
                .and_then(Value::as_u64)
                .unwrap_or(0);
            unit_kinds.insert(unit.kind.clone(), json!(count + 1));
        }
        let verdicts = snapshot
            .member_verdicts
            .iter()
            .map(consult_verdict_row)
            .collect::<Vec<_>>();
        let synthesis = consult_synthesis_detail(snapshot.synthesis_result.as_ref());
        let detail = reply
            .as_object_mut()
            .expect("consult list row is an object");
        if let Some(reason) =
            prefrontal_base::llm_runner_consumer::provider_message::last_provider_refusal_reason(
                &snapshot.attempts,
            )
        {
            detail.insert("lastRefusalReason".to_string(), json!(reason));
        }
        detail.insert("requestedPlan".to_string(), requested);
        detail.insert(
            "requestedPlanIsDefault".to_string(),
            json!(requested_plan_is_default),
        );
        detail.insert("executedPlan".to_string(), executed);
        let latest = panels.last();
        if let Some(seating) = panel_seating_from_snapshot_round(&snapshot, latest, None) {
            detail.insert("panelSeating".to_string(), json!(seating));
        }
        if let Some(meta) = latest
            .and_then(|round| round.selection_meta_json.as_deref())
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        {
            detail.insert("selectionMeta".to_string(), meta);
        }
        detail.insert("clamps".to_string(), clamps);
        let campaign = matches!(snapshot.consult.kind, ConsultKind::Spec)
            .then(|| ports.store().get_campaign(&consult_id))
            .transpose()?
            .flatten();
        let withdrawals = spec_ruling_withdrawal_view(ports.store().as_ref(), &consult_id)?;
        if withdrawals != json!([]) {
            detail.insert("withdrawnRulings".to_string(), withdrawals);
        }
        if snapshot.consult.kind == ConsultKind::Spec {
            let validation_only = ports
                .store()
                .get_spec_validation(&consult_id)
                .map_err(|error| ManagerOpError::store(error))?
                .is_some_and(|marker| marker.validation_only);
            detail.insert("validationOnly".to_string(), json!(validation_only));
            if let Some(campaign) = campaign.as_ref() {
                let rounds = ports.store().list_spec_rounds(&consult_id)?;
                detail.insert(
                    "holdingReason".to_string(),
                    json!(campaign.holding_reason.map(|reason| reason.token())),
                );
                detail.insert(
                    "specRoundsUsed".to_string(),
                    json!(campaign.spec_rounds_ran()),
                );
                detail.insert("specRoundCap".to_string(), json!(campaign.spec_round_cap));
                let ruling_counts = self.spec_recorded_chair_ruling_counts(ports, campaign)?;
                detail.insert(
                    "recordedChairRulingRecords".to_string(),
                    json!(ruling_counts.records),
                );
                detail.insert(
                    "recordedChairRulingItems".to_string(),
                    json!(ruling_counts.items),
                );
                detail.insert(
                    "rulingApplication".to_string(),
                    self.spec_ruling_application_view(ports, &snapshot, campaign)?,
                );
                if AskStore::get(
                    ports.store().as_ref(),
                    &spec_ruling_application_park_ask_id(&consult_id),
                )
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .is_some_and(|ask| ask.canceled_at.is_none())
                    && !campaign.phase.is_terminal()
                {
                    detail.insert(
                        "holdingPhase".to_string(),
                        json!("ruling_application_parked"),
                    );
                    detail.insert(
                        "holdingReason".to_string(),
                        json!("ruling_application_failed"),
                    );
                    detail.insert(
                        "enginePhase".to_string(),
                        json!(snapshot.consult.phase.token()),
                    );
                } else if let Some(ask) =
                    spec_aggregator_credit_park_ask(ports, &consult_id, campaign.phase)?
                {
                    detail.insert(
                        "holdingPhase".to_string(),
                        json!("aggregator_credit_parked"),
                    );
                    detail.insert(
                        "holdingReason".to_string(),
                        json!(PINNED_ROUTE_ACCOUNT_REFUSED),
                    );
                    detail.insert(
                        "enginePhase".to_string(),
                        json!(snapshot.consult.phase.token()),
                    );
                    detail.insert("waitsFor".to_string(), json!(ask.question));
                }
                detail.insert(
                    "evidenceRegather".to_string(),
                    crate::spec::regather::spec_regather_view(
                        crate::spec::regather::SpecRegatherSpend::of(snapshot.attempts.iter()),
                        &ports
                            .store()
                            .list_spec_evidence_regathers(&campaign.campaign_id)
                            .map_err(ManagerOpError::store)?,
                    ),
                );
                // An unreadable stored fold is reported as such. Rendering an empty
                // document in its place showed a blank spec and the default mint
                // policy as though they were what the campaign holds.
                match stored_spec_document(campaign) {
                    Ok(spec_document) => {
                        detail.insert(
                            "mintInForce".to_string(),
                            json!(spec_document.mint.display_line()),
                        );
                        detail.insert(
                            "specDocument".to_string(),
                            serde_json::to_value(&spec_document).unwrap_or(Value::Null),
                        );
                        detail.insert(
                            "specSizeLine".to_string(),
                            json!(spec_document_size_line(&spec_document)),
                        );
                    }
                    Err(error) => {
                        detail.insert("specDocument".to_string(), Value::Null);
                        detail.insert("specDocumentError".to_string(), json!(error.message));
                    }
                }
                detail.insert(
                    "slicePlan".to_string(),
                    campaign
                        .slice_plan_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str(raw).ok())
                        .unwrap_or(Value::Null),
                );
                detail.insert("specFindingCounts".to_string(), json!(rounds.iter().map(|round| json!({
                    "round": round.round,
                    "counts": serde_json::from_str::<Value>(&round.finding_counts_json).unwrap_or(Value::Null),
                })).collect::<Vec<_>>()));
                if let Some(ask) =
                    AskStore::get_active_for_task(ports.store().as_ref(), &consult_id)
                        .map_err(|error| ManagerOpError::store(error.to_string()))?
                        .filter(|ask| ask.request_id.starts_with("owner-loop-wall-"))
                {
                    detail.insert("holding".to_string(), json!(ask.question));
                    detail.insert(
                        "statusToken".to_string(),
                        json!(ask.question.lines().next().unwrap_or_default()),
                    );
                }
            }
        }
        let pending_owner_ask = ports
            .store()
            .list_pending_owner_loop_asks()
            .map_err(|error| ManagerOpError::store(error))?
            .into_iter()
            .rev()
            .find(|ask| {
                ask.asker_session_id == consult_id || ask.task_id.as_deref() == Some(&consult_id)
            });
        if let Some(ask) = pending_owner_ask {
            detail.insert("pendingAskId".to_string(), json!(ask.request_id));
            let mut ask_val = serde_json::to_value(&ask).unwrap_or(Value::Null);
            if let Some(context) = ask.context.as_deref() {
                if let Some(path) = prefrontal_base::athena_render::extract_report_path(context) {
                    if let Some(obj) = ask_val.as_object_mut() {
                        if !obj.contains_key("reportPath") {
                            obj.insert("reportPath".to_string(), json!(path));
                        }
                    }
                }
            }
            detail.insert("pendingAsk".to_string(), ask_val);
        }
        if let Some(reason) = ports
            .store()
            .campaign_route_disposition_reason(&consult_id)?
        {
            detail.insert(
                "routeDisposition".to_string(),
                json!({"route": "verdict", "reason": reason}),
            );
        }
        // Parked means `CampaignRecord::is_escalation_parked`, the same check refire
        // admission applies, so this view and a refire never disagree on it.
        let escalation_parked = campaign
            .as_ref()
            .is_some_and(CampaignRecord::is_escalation_parked);
        let mint_wait = spec_owner_mint_wait(ports.store().as_ref(), &consult_id)
            .map_err(ManagerOpError::store)?;
        let current_phase = if let Some(wait) = mint_wait.as_ref() {
            wait.phase
        } else if escalation_parked {
            SpecHoldingReason::EscalationParked.token()
        } else {
            snapshot.consult.phase.token()
        };
        let current_round = if escalation_parked {
            ports
                .store()
                .list_spec_rounds(&consult_id)
                .map_err(ManagerOpError::store)?
                .last()
                .map(|round| round.round)
                .unwrap_or(snapshot.consult.round)
        } else {
            snapshot.consult.round
        };
        detail.insert(
            "currentPhase".to_string(),
            json!({
                "phase": current_phase,
                "round": current_round,
                "epoch": snapshot.consult.phase_epoch,
                "enteredAtMs": snapshot.consult.updated_at,
                "enginePhase": snapshot.consult.phase.token(),
                "engineRound": snapshot.consult.round,
            }),
        );
        detail.insert("attempts".to_string(), Value::Array(attempts));
        if let Some(raw) = ports
            .store()
            .consult_routing_wait(&consult_id)
            .map_err(ManagerOpError::store)?
            .filter(|_| !snapshot.consult.phase.is_terminal())
        {
            use prefrontal_base::routing_wait::RoutingWait;
            if let Some(message) = RoutingWait::review_model_wait_message(&raw) {
                detail.insert("routingWaitMessage".to_string(), json!(message));
            }
            if let Some(wait) = RoutingWait::from_error_json(Some(&raw)) {
                detail.insert("routingWait".to_string(), json!(wait));
            }
        }
        let token_usage = if snapshot.attempts.is_empty() {
            ports
                .store()
                .get_consult_usage_summary(&consult_id)
                .map_err(ManagerOpError::store)?
                .map(|summary| token_usage_rollup_from_summary(&summary))
                .unwrap_or_else(|| token_usage_rollup(&snapshot.attempts))
        } else {
            token_usage_rollup(&snapshot.attempts)
        };
        detail.insert("tokenUsage".to_string(), token_usage);
        detail.insert(
            "evidence".to_string(),
            json!({ "count": evidence.len(), "unitKinds": unit_kinds }),
        );
        // What the gather phase contributed to the package the panel reviews. A
        // gather whose every attempt failed is a designed fallback (the review
        // proceeds on the frozen includes), and a head reading this view must be
        // able to tell that apart from a review backed by gathered evidence.
        let include_units = evidence
            .iter()
            .filter(|unit| unit.kind == "include")
            .count();
        let mut gather_provenance = gather_provenance_view(
            executed_plan(&snapshot).ok().map(|plan| plan.gather),
            snapshot.consult.gather_done_at.is_some(),
            snapshot.consult.gatherer_failed,
            &phase_attempts(&snapshot, ConsultPhase::Gather),
            include_units,
            evidence.len() - include_units,
        );
        if snapshot.consult.kind == ConsultKind::Spec {
            let units = evidence
                .iter()
                .filter_map(|record| evidence_record_to_unit(record).ok())
                .collect::<Vec<_>>();
            let warning = crate::spec::evidence_paths::package_warnings(
                &snapshot.consult.prompt_json,
                &units,
                Path::new(&snapshot.consult.repository_root()),
            );
            if !warning.is_empty() {
                gather_provenance["text"] = json!(format!(
                    "{}\n{}",
                    gather_provenance["text"].as_str().unwrap_or_default(),
                    warning.trim_end()
                ));
            }
        }
        detail.insert("gatherProvenance".to_string(), gather_provenance);
        // A consult pinned at a named ref (athena's `evidence.ref`, or a spec
        // draft's `integration_ref`) reads every file at that ref's commit, not
        // at the repository's HEAD; show which commit that is.
        if let (Some(revision), Some(head_sha)) = (
            snapshot.consult.evidence_ref.as_deref(),
            snapshot.consult.evidence_head_sha.as_deref(),
        ) {
            detail.insert(
                "evidenceRef".to_string(),
                json!({ "ref": revision, "headSha": head_sha }),
            );
        }
        // Report the files frozen from `evidence.include` (declared in a spec
        // draft's front matter or passed as the athena call's parameter) so a
        // caller can see what the gather, the panel and the aggregator read beyond
        // the pinned commit.
        let all_includes = parse_evidence_includes(&snapshot.consult)?;
        let included = all_includes
            .clone()
            .into_iter()
            .filter(|record| !record.prompt_named && record.is_frozen())
            .collect::<Vec<_>>();
        let mut foreign = std::collections::BTreeMap::<String, Value>::new();
        for record in all_includes.iter().filter(|record| record.is_frozen()) {
            if let Some(source) = &record.foreign {
                let repo = foreign
                    .entry(format!("{}@{}", source.repository, source.head_sha))
                    .or_insert_with(|| {
                        json!({
                            "repository": source.repository,
                            "headSha": source.head_sha,
                            "files": [],
                        })
                    });
                repo["files"].as_array_mut().unwrap().push(json!({
                    "path": source.original_path,
                    "frozenPath": record.path,
                    "freeze": source.freeze,
                    "sha256": record.sha256,
                }));
            }
        }
        if !foreign.is_empty() {
            detail.insert(
                "foreignEvidence".into(),
                json!(foreign.into_values().collect::<Vec<_>>()),
            );
        }
        // A spec refire records where its evidence list came from (the source
        // campaign's draft, a rulings file's front matter, or the draft's list
        // with front matter entries added). Show it even when the list is
        // empty, since an empty inherited list can be the mistake.
        let include_source = serde_json::from_str::<Value>(&snapshot.consult.prompt_json)
            .ok()
            .and_then(|prompt| {
                prompt
                    .get("evidenceIncludeSource")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            });
        if !included.is_empty() || include_source.is_some() {
            let mut includes = json!({
                "paths": included.iter().map(evidence_include_display).collect::<Vec<_>>(),
                "totalBytes": included.iter().map(|record| record.bytes).sum::<u64>(),
            });
            prefrontal_base::athena_render::add_include_counts(
                &snapshot.consult.prompt_json,
                &mut includes,
            );
            if let Some(source) = include_source {
                includes["source"] = json!(source);
            }
            // The view lists only the first files; past that, write every
            // frozen file with its size, digest and source to a manifest beside
            // the consult's report so the caller can read the whole set. The
            // records never change after the fire, so rewriting it on a later
            // view writes the same bytes.
            if included.len() > prefrontal_base::athena_render::EVIDENCE_INCLUDES_LISTED {
                match write_evidence_manifest(&snapshot.consult, &included) {
                    Ok(path) => includes["manifestPath"] = json!(path.to_string_lossy()),
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN evidence manifest for consult {consult_id} not written: {error}"
                    ),
                }
            }
            detail.insert("evidenceIncludes".to_string(), includes);
        }
        let named_paths = named_path_placements(
            &snapshot.consult,
            &evidence
                .iter()
                .filter_map(|record| evidence_record_to_unit(record).ok())
                .collect::<Vec<_>>(),
        );
        if !named_paths.is_empty() {
            detail.insert("namedPaths".to_string(), Value::Array(named_paths));
        }
        detail.insert("verdicts".to_string(), Value::Array(verdicts));
        detail.insert("synthesis".to_string(), synthesis);
        detail.insert(
            "notify".to_string(),
            // The store reports pruned wake rows as `no_longer_retained`.
            // Before completion no row is expected; terminal absence means no wake was created.
            json!({ "status": notify_status.unwrap_or_else(|| if snapshot.consult.phase.is_terminal() { "not_created" } else { "on completion" }.to_string()) }),
        );
        detail.insert("role".to_string(), json!(snapshot.consult.role.token()));
        if let Some(parent_id) = snapshot.consult.parent_consult_id.as_deref() {
            detail.insert("parentConsultId".to_string(), json!(parent_id));
        }
        if let Some(partition_id) = snapshot.consult.partition_id {
            detail.insert("partitionId".to_string(), json!(partition_id));
        }
        // What the partitioner sized and why it did or did not split, so a
        // caller can see the scope behind a partition parent (or behind an
        // audit that stayed whole).
        let planning_decision = ports
            .store()
            .get_partition_planning_decision(&consult_id)
            .ok()
            .flatten();
        if let Some(decision) = planning_decision.as_ref() {
            detail.insert(
                "partitionScope".to_string(),
                json!(decision.decision.scope_summary()),
            );
        }
        if snapshot.consult.role == ConsultRole::PartitionParent {
            if let Some(result) = snapshot
                .synthesis_result
                .as_ref()
                .and_then(|result| serde_json::from_str::<Value>(&result.result_json).ok())
            {
                let partitions = result["partitions"].as_array().cloned().unwrap_or_default();
                detail.insert(
                    "partitionVerdicts".to_string(),
                    json!(partitions
                        .iter()
                        .filter(|partition| partition_has_material(partition))
                        .collect::<Vec<_>>()),
                );
                detail.insert(
                    "lostPartitions".to_string(),
                    json!(partitions
                        .iter()
                        .filter(|partition| !partition_has_material(partition))
                        .collect::<Vec<_>>()),
                );
            }
            if let Some(decision) = planning_decision {
                if let PartitionPlanningDecision::Promoted { plan } = decision.decision {
                    detail.insert(
                        "partitionPlan".to_string(),
                        json!({
                            "partitionCount": plan.partitions.len(),
                            "planDigest": plan.plan_digest,
                            "splitterBasis": plan.splitter_basis.token(),
                            "sentinels": plan.sentinels,
                            "partitions": plan.partitions.iter().map(|partition| json!({
                                "partitionId": partition.partition_id,
                                "generation": partition.generation,
                                "fileFence": partition.file_fence,
                                "estimatedInputTokens": partition.estimated_input_tokens,
                            })).collect::<Vec<_>>(),
                        }),
                    );
                }
            }
            if let Ok(children) = ports.store().partition_children_for_display(&consult_id) {
                let child_rows = children
                    .into_iter()
                    .map(|child| {
                        json!({
                            "consultId": child.consult_id,
                            "partitionId": child.partition_id,
                            "phase": child.phase.token(),
                            "round": child.round,
                            "updatedAtMs": child.updated_at,
                            "verdictCount": child.verdict_count,
                            "terminalReason": child.terminal_reason,
                        })
                    })
                    .collect::<Vec<_>>();
                detail.insert("partitionChildren".to_string(), json!(child_rows));
            }
        }
        if snapshot.consult.phase.is_terminal() {
            if let Some(path) = self.consult_output_path(ports, &consult_id)? {
                detail.insert("outputPath".to_string(), json!(path));
            }
        }
        Ok(render_failure_value(&reply))
    }

    pub fn consult_output_path(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
    ) -> Result<Option<String>, ManagerOpError> {
        // The report path is a fact of the consult, not of its caller notice: the
        // notice may never have been posted (no inbox target) or delivered.
        let consult = ports
            .store()
            .get_consult(consult_id)
            .map_err(|error| ManagerOpError::store(error))?;
        Ok(consult_notice_output_path(ports, consult_id)?.or_else(|| {
            consult
                .filter(|consult| consult.phase.is_terminal())
                .and_then(|consult| {
                    consult_report_output_path(&consult.caller_directory, consult_id)
                })
        }))
    }

    pub async fn athena_cancel_op(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let consult_id = req_str(&params, "consultId")?;
        let consult = ports
            .store()
            .get_consult(&consult_id)
            .map_err(|error| ManagerOpError::store(error))?
            .ok_or_else(|| {
                ManagerOpError::invalid(format!("consult {consult_id} was not found"))
            })?;
        if consult.phase.is_terminal() {
            return Ok(json!({
                "state": "already_terminal",
                "phase": consult.phase.token(),
                "terminalReason": consult.terminal_reason,
            }));
        }

        match consult.kind {
            ConsultKind::Verdict => {
                let snapshot = ports
                    .store()
                    .get_consult_snapshot(&consult_id)
                    .map_err(|error| ManagerOpError::store(error))?
                    .ok_or_else(|| ManagerOpError::corrupt("verdict consult disappeared"))?;
                let outcome = self
                    .terminalize_consult(
                        ports.clone(),
                        &snapshot,
                        ConsultPhase::Failed,
                        "canceled",
                        None,
                    )
                    .await?;
                Ok(match outcome {
                    ConsultCasOutcome::Applied { .. } => json!({
                        "state": "canceled",
                        "phase": "failed",
                        "terminalReason": "canceled",
                    }),
                    ConsultCasOutcome::Lost => json!({ "state": "racing" }),
                })
            }
            ConsultKind::Spec => {
                let phase = CampaignPhase::parse(consult.phase.token()).ok_or_else(|| {
                    ManagerOpError::invalid("spec phase cannot be canceled from this arm")
                })?;
                let snapshot = ports
                    .store()
                    .get_consult_snapshot(&consult_id)
                    .map_err(|error| ManagerOpError::store(error))?
                    .ok_or_else(|| {
                        ManagerOpError::corrupt("spec consult disappeared before cancellation")
                    })?;
                let outcome = self
                    .fail_spec_consult(ports.as_ref(), &snapshot, phase, "canceled")
                    .await?;
                self.kick_consult(ports.as_ref(), consult_id);
                Ok(match outcome {
                    MutationOutcome::Applied | MutationOutcome::ExistingIdentical => {
                        json!({ "state": "canceled", "phase": "failed", "terminalReason": "canceled" })
                    }
                    MutationOutcome::LostGeneration => json!({ "state": "racing" }),
                })
            }
        }
    }

    /// Consult-owned clarification asks have no manager-task row, but the existing background
    /// prompt flow resolves its id through `manager.get_task`. Expose a view only while a live
    /// clarification can be answered; task lists remain backed exclusively by manager-task rows.
    pub fn pending_consult_clarification_task_view(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
    ) -> Result<Option<Value>, ManagerOpError> {
        let Some(consult) = ports
            .store()
            .get_consult(consult_id)
            .map_err(|error| ManagerOpError::store(error))?
        else {
            return Ok(None);
        };
        if consult.kind != ConsultKind::Spec || consult.phase != LifecyclePhase::Clarify {
            return Ok(None);
        }
        let Some(parent_session_id) = consult.caller_session.clone() else {
            return Ok(None);
        };
        let Some(campaign) = ports
            .store()
            .get_campaign(consult_id)
            .map_err(|error| ManagerOpError::store(error))?
        else {
            return Ok(None);
        };
        if campaign.phase != CampaignPhase::Clarify {
            return Ok(None);
        }
        let clarifications =
            AskStore::list_pending_parent_asks_for_task(ports.store().as_ref(), consult_id)
                .map_err(|error| ManagerOpError::store(error))?
                .into_iter()
                .filter(|ask| {
                    is_consult_owned_clarification_ask(ask) && ask.asker_session_id == consult_id
                })
                .collect::<Vec<_>>();
        if clarifications.len() > 1 {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: consult {consult_id} has {} pending clarification asks; answering the oldest",
                clarifications.len()
            );
        }
        let Some(ask) = clarifications.into_iter().next() else {
            return Ok(None);
        };
        let draft = campaign
            .spec_draft_path
            .as_deref()
            .unwrap_or(consult.caller_directory.as_str());
        Ok(Some(json!({
            "backgroundTaskId": consult_id,
            "parentSessionId": parent_session_id,
            "parentMessageId": "",
            "description": format!("Spec campaign clarify: {draft}"),
            "prompt": "",
            "agent": "athena",
            "taskState": "running",
            "statusSnapshot": "running",
            "awaitingParent": { "question": ask.question, "askedAt": ask.asked_at },
        })))
    }

    pub async fn athena_consult_op(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        for key in [
            "roster",
            "rosterByClass",
            "selectionMode",
            "effectiveConfig",
        ] {
            if params.get(key).is_some() {
                return Err(ManagerOpError::invalid(format!("athena.consult no longer takes {key}: the panel is chosen by routing. Leave {key} out.")));
            }
        }
        let params: AthenaConsultParams = serde_json::from_value(params).map_err(|error| {
            ManagerOpError::invalid(format!("invalid athena.consult params: {error}"))
        })?;
        if params.campaign.is_some() || params.requested_kind.as_deref() == Some("campaign") {
            return Err(ManagerOpError::invalid("Athena runs verdict consults only; experiment mode was removed. Send the request without requestedKind campaign."));
        }
        if params.refire.is_some() {
            let params = serde_json::to_value(params)
                .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
            let result = self
                .spec
                .refire(&OwnedCampaignCx::new(self, ports.clone()), params)
                .await?;
            ports.rearm_recovery(RecoveryRearmSite::SpecCreate);
            return Ok(result);
        }
        self.start_athena_request(ports.clone(), params, "athena.consult")
            .await
    }

    /// Schedule a consult drive after the ask CAS records an answer. State and exact
    /// ask identity checks prevent an unrelated ask from advancing a spec campaign.
    pub fn wake_consult_answer(&self, ports: Arc<dyn CampaignPorts>, ask: &AskRequest) -> bool {
        let Some(consult_id) = ask.task_id.as_deref() else {
            return false;
        };
        let Some(consult) = ports.store().get_consult(consult_id).ok().flatten() else {
            return false;
        };
        let Some(campaign) = ports.store().get_campaign(consult_id).ok().flatten() else {
            return false;
        };
        ports.rearm_recovery(match consult.kind {
            ConsultKind::Spec => RecoveryRearmSite::SpecAnswer,
            _ => RecoveryRearmSite::ConsultAnswer,
        });
        let clarification = is_consult_owned_clarification_ask(ask)
            && ask.asker_session_id == consult_id
            && consult.kind == ConsultKind::Spec
            && consult.phase == LifecyclePhase::Clarify
            && campaign.phase == CampaignPhase::Clarify;
        let owner_loop = consult.kind == ConsultKind::Spec
            && consult.phase == LifecyclePhase::Fanout
            && campaign.phase == CampaignPhase::Fanout
            && campaign.holding_reason == Some(SpecHoldingReason::EscalationParked)
            && is_spec_owner_loop_ask(ask, consult_id, consult.round.saturating_sub(1).max(0));
        // Any answer to a ruling-application park re-enters the drive: one that
        // accepts the parked candidate stores it there and the campaign moves on.
        let ruling_park = consult.kind == ConsultKind::Spec
            && consult.round == 0
            && matches!(campaign.phase, CampaignPhase::Fanout | CampaignPhase::Merge)
            && ask.request_id == spec_ruling_application_park_ask_id(consult_id);
        let provider_wall = consult.kind == ConsultKind::Spec
            && matches!(
                consult.phase,
                LifecyclePhase::Fanout | LifecyclePhase::Merge
            )
            && provider_wall::is_provider_wall_ask(ask, consult_id);
        if !clarification && !owner_loop && !ruling_park && !provider_wall {
            return false;
        }
        self.kick_consult(ports.as_ref(), consult_id.to_string());
        true
    }

    pub fn kick_consult(&self, ports: &dyn CampaignPorts, consult_id: String) {
        // The component owns coalescing and single-flight coordination. This
        // composition-root port only supplies the explicitly named drive seam.
        self.consult.kick(
            Arc::new(OwnedCampaignCx::new(self, ports.clone_campaign_ports())),
            consult_id,
        );
    }
}

pub fn short_consult_id(consult_id: &str) -> String {
    consult_id
        .strip_prefix("ct_")
        .unwrap_or(consult_id)
        .chars()
        .take(8)
        .collect()
}

/// Routing's account-affinity key for one consult seat: every round and retry
/// of the same seat yields the same key. The subject is digested because it
/// can be free text of any length (a gather subject is the search request).
pub fn consult_conversation_key(consult_id: &str, subject_key: &str, phase: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(subject_key.as_bytes());
    let subject: String = digest
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("consult:{consult_id}:{subject}:{phase}")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AthenaConsultParams {
    pub prompt: String,
    #[serde(default)]
    pub evidence: Option<AthenaEvidenceParams>,
    pub caller_kind: String,
    #[serde(default)]
    pub caller_session: Option<String>,
    pub caller_provider_id: String,
    pub caller_directory: String,
    #[serde(default)]
    caller_harness: Option<String>,
    #[serde(default)]
    pub available_models: Vec<String>,
    #[serde(default)]
    pub exclude_route_keys: Vec<String>,
    #[serde(default)]
    pub subscription_keys: Vec<String>,
    #[serde(default)]
    pub panel_spec_override: Option<Value>,
    #[serde(default)]
    pub panel_context: Option<String>,
    /// The caller can explicitly request the spec pipeline. Classification still
    /// chooses its parameters, but must not replace that requested pipeline.
    #[serde(default)]
    pub requested_kind: Option<String>,
    /// Terminal spec campaign whose accepted sections seed a new spec fire.
    #[serde(default)]
    pub refire: Option<String>,
    /// Optional absolute Markdown file containing normative chair rulings.
    #[serde(default)]
    pub rulings: Option<String>,
    #[serde(skip)]
    pub inline_refire_rulings: Option<String>,
    #[serde(skip)]
    pub(crate) refire_wall_ask: Option<String>,
    // Panel exclusions are separate from the caller exclusions so an owner
    // roster does not constrain the classifier, gatherer or synthesizer.
    #[serde(skip)]
    pub(crate) refire_panel_exclusions: Vec<String>,
    /// Optional absolute draft path; on refire, its section bodies replace the
    /// source campaign's accepted sections.
    #[serde(default)]
    pub draft: Option<String>,
    /// Optional absolute path to a rulings file read from disk at refire; the
    /// file's content is used exactly like inline prompt rulings. Exclusive
    /// with `prompt`.
    #[serde(default, alias = "prompt_file")]
    pub prompt_file: Option<String>,
    /// Optional cap written into the assembled draft's front matter.
    #[serde(default, alias = "rounds_cap")]
    pub rounds_cap: Option<i64>,
    /// Git ref written into the assembled refire draft's front matter, and from
    /// there onto the successor campaign row. This is the executable form of the
    /// mint refusal that asks for an integration ref: without it the only way to
    /// set the field on an existing lineage was a hand UPDATE on the store.
    #[serde(default, alias = "integration_ref")]
    pub integration_ref: Option<String>,
    /// Refire execution shape. Full preserves the ordinary panel pipeline;
    /// mint_only regenerates one machine plan and enters the mint gates.
    #[serde(default)]
    pub mode: SpecRefireMode,
    /// Internal lineage metadata copied into the new consult envelope until spec
    /// classification creates its campaign record.
    #[serde(default)]
    pub refired_from: Option<String>,
    /// Source evidence pack whose pinned SHA and included bytes are inherited by a refire.
    #[serde(default)]
    pub evidence_reused_from: Option<String>,
    /// Set by a spec refire whose rulings front matter replaces the evidence
    /// list (`evidence: { replace: true, include: [...] }`). An inherited include
    /// the new list no longer names is then dropped rather than carried over.
    /// A refire that only adds entries leaves this false. Never read from the wire.
    #[serde(skip)]
    pub evidence_include_replaced: bool,
    /// Set by a spec refire: the evidence entries its source campaign was fired with.
    /// Entries of this fire that are among them keep the files frozen for them, and
    /// nothing of those is read from disk. Never read from the wire.
    #[serde(skip)]
    pub evidence_include_inherited: Vec<String>,
    /// Set by a spec refire: where the evidence list it runs on came from (the
    /// source campaign's draft, a rulings file's front matter, or the draft's
    /// list with front matter entries added). Recorded in
    /// the consult envelope so the consult detail can name it. Never read from the wire.
    #[serde(skip)]
    pub evidence_include_source: Option<String>,
    /// Set by a spec refire that keeps its source campaign's pinned evidence
    /// commit. The fire pins evidence at this commit instead of resolving the
    /// draft's `integration_ref` again, because that branch may have moved
    /// since the source fired. Never read from the wire.
    #[serde(skip)]
    pub inherited_evidence_pin: Option<InheritedEvidencePin>,
    /// Set by a spec refire: the rulings and withdrawals it adds to the ledger of its
    /// source campaign, stored together with the successor. Never read from the wire.
    #[serde(skip)]
    pub(crate) refire_ledger_entries: Vec<prefrontal_core_store::InsertSpecDecisionInput>,
    /// Set by a spec refire whose source campaign runs on a branch nobody named. The
    /// assembled draft writes that branch down, and it still isn't a branch the
    /// owner chose. Never read from the wire.
    #[serde(skip)]
    pub(crate) unnamed_integration_ref: Option<String>,
    #[serde(default)]
    campaign: Option<Value>,
    /// The project root a spec campaign runs in when its draft names one with
    /// `root:`. Never read from the wire: the fire sets it only after admitting
    /// that root, and evidence is then pinned there instead of in the caller's
    /// directory.
    #[serde(skip)]
    pub repository_root: Option<String>,
}

pub fn effective_athena_config(value: &Value) -> Result<EffectiveAthenaConfig, ManagerOpError> {
    let parse_error = || {
        ManagerOpError::invalid("Prefrontal's applied Athena settings don't parse, so the consult wasn't started. Check the athena section of prefrontal.jsonc.")
    };
    let rigor = value
        .pointer("/athena/rigor")
        .map(|v| serde_json::from_value(v.clone()).map_err(|_| parse_error()))
        .transpose()?
        .unwrap_or_else(|| EffectiveRigorConfig {
            user_ceiling: default_rigor_ceiling(),
        });
    Ok(EffectiveAthenaConfig {
        max_panel_size: None,
        iq_floor: None,
        rigor: Some(rigor),
        partitioning: None,
        synthesizer: None,
    })
}

/// Snapshot the rigor ceiling from core's config files. Routing owns model choice,
/// so roster, panel-width, IQ-floor and synthesizer settings are excluded from new consult rows.
#[cfg(any(test, feature = "test-support"))]
pub fn effective_athena_config_from_paths(
    global: &Path,
    project: &Path,
) -> Result<EffectiveAthenaConfig, ManagerOpError> {
    let mut config = EffectiveAthenaConfig {
        max_panel_size: None,
        iq_floor: None,
        rigor: Some(EffectiveRigorConfig {
            user_ceiling: default_rigor_ceiling(),
        }),
        partitioning: None,
        synthesizer: None,
    };
    for path in [global, project] {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(ManagerOpError::invalid(format!(
                    "{}: {error}",
                    path.display()
                )))
            }
        };
        let document = subc_jsonc::jsonc_to_json(&text)
            .map_err(|error| ManagerOpError::invalid(format!("{}: {error}", path.display())))?;
        let document: Value = serde_json::from_str(&document)
            .map_err(|error| ManagerOpError::invalid(format!("{}: {error}", path.display())))?;
        let Some(athena) = document.get("athena") else {
            continue;
        };
        if let Some(rigor) = athena.get("rigor") {
            config.rigor = Some(serde_json::from_value(rigor.clone()).map_err(|error| {
                ManagerOpError::invalid(format!("{}: athena.rigor: {error}", path.display()))
            })?);
        }
    }
    if !matches!(
        config
            .rigor
            .as_ref()
            .map(|rigor| rigor.user_ceiling.as_str()),
        Some("r1" | "r2" | "r3")
    ) {
        return Err(ManagerOpError::invalid(
            "athena.rigor.user_ceiling must be r1, r2, or r3",
        ));
    }
    Ok(config)
}

impl AthenaConsultParams {
    /// The repository this fire's evidence is read from: the admitted campaign
    /// root when the draft named one, otherwise the caller's directory.
    pub fn repository_directory(&self) -> &str {
        self.repository_root
            .as_deref()
            .unwrap_or(&self.caller_directory)
    }
}

/// The ref a source campaign's evidence was pinned at and the commit it named
/// then, carried into a refire that keeps that pin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InheritedEvidencePin {
    pub revision: String,
    pub head_sha: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AthenaEvidenceParams {
    #[serde(default, rename = "ref")]
    pub revision: Option<String>,
    #[serde(default)]
    pub include: Vec<String>,
}

/// What makes two prompt consults the same request: the prompt and the fields
/// that shape how it is answered (requested pipeline, panel context and
/// override) plus the evidence request as asked (the
/// ref and include paths, not the bytes they resolve to). The caller session and
/// directory are matched as columns next to it. Stored with the consult so a
/// repeat of an unanswered call can find the consult the first call started.
pub fn prompt_consult_identity(params: &AthenaConsultParams) -> Value {
    let evidence = params.evidence.clone().unwrap_or_default();
    json!({
        "prompt": params.prompt,
        "requestedKind": params.requested_kind,
        "panelContext": params
            .panel_context
            .as_deref()
            .filter(|context| !context.trim().is_empty()),
        "panelSpecOverride": params.panel_spec_override,
        "evidence": {
            "ref": evidence.revision.filter(|revision| !revision.is_empty()),
            "include": evidence.include,
        },
    })
}

/// The athena.consult reply for a repeat that adopted a live identical consult.
pub fn adopted_prompt_consult_reply(consult_id: &str) -> Value {
    json!({ "consultId": consult_id, "state": "running", "adopted": true })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveAthenaConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_panel_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iq_floor: Option<EffectiveIqFloorConfig>,
    /// Optional partitioning knobs. Absent config keeps the plan-level defaults
    /// so older plugins remain valid without a required wire field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) partitioning: Option<EffectivePartitioningConfig>,
    #[serde(default)]
    pub(super) rigor: Option<EffectiveRigorConfig>,
    /// Optional synthesizer pin. When set, the aggregator seat runs on this
    /// route instead of inheriting the first seated panel member's route. Pins
    /// bypass routing exclusions by design (same as roster pins); failure falls
    /// back through the existing successor machinery, which reroutes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) synthesizer: Option<EffectiveSynthesizerConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveSynthesizerConfig {
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectivePartitioningConfig {
    #[serde(default, alias = "max_partitions")]
    pub(super) max_partitions: Option<usize>,
}

pub fn load_consult_retention_days(store: &Arc<AlfonsoCoreStore>) -> Result<(i64, i64), String> {
    fn read_days(store: &Arc<AlfonsoCoreStore>, key: &str, default: i64) -> Result<i64, String> {
        let raw = store
            .load_module_config(key)
            .map_err(|error| error.to_string())?;
        parse_retention_days(raw.as_deref(), key, default)
    }
    Ok((
        read_days(store, "llm_attempt_retention_days", 7)?,
        read_days(store, "consult_child_retention_days", 14)?,
    ))
}

fn consult_notice_output_path(
    ports: &dyn CampaignPorts,
    consult_id: &str,
) -> Result<Option<String>, ManagerOpError> {
    // Legacy notice intents and spec failure reports carry the published path.
    for effect_id in [
        format!("notify-consult-{consult_id}-publication-restored"),
        format!("notify-consult-{consult_id}"),
    ] {
        let payload = ports
            .store()
            .get_intent(&effect_id)
            .map_err(|error| ManagerOpError::store(error))?
            .and_then(|intent| serde_json::from_str::<Value>(&intent.payload_json).ok());
        if let Some(path) = payload.as_ref().and_then(|payload| {
            payload
                .get("path")
                .or_else(|| payload.get("output_path"))
                .and_then(Value::as_str)
        }) {
            return Ok(Some(
                prefrontal_core::stored_path::resolve_stored_path(path)
                    .to_string_lossy()
                    .into_owned(),
            ));
        }
    }
    Ok(None)
}

fn consult_report_output_path(caller_directory: &str, consult_id: &str) -> Option<String> {
    // The terminal transition publishes the report; a failed write leaves no file.
    let report = published_consult_output_path(caller_directory, consult_id);
    report
        .is_file()
        .then(|| report.to_string_lossy().into_owned())
}

pub fn consult_list_row(
    observation: &prefrontal_core_store::ConsultObservationRecord,
) -> Result<Value, ManagerOpError> {
    let prompt = serde_json::from_str::<Value>(&observation.consult.prompt_json)
        .map_err(|error| ManagerOpError::corrupt(format!("consult prompt envelope: {error}")))?;
    let question = prompt
        .get("prompt")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let consult = &observation.consult;
    Ok(render_consult_list_row(&ConsultListRecord {
        ordinal: observation.ordinal,
        consult_id: consult.consult_id.as_str().into(),
        kind: consult.kind,
        role: consult.role,
        phase: consult.phase,
        round: consult.round,
        caller_session: consult.caller_session.as_deref().map(Cow::Borrowed),
        caller_directory: consult.caller_directory.as_str().into(),
        parent_consult_id: consult.parent_consult_id.as_deref().map(Cow::Borrowed),
        partition_id: consult.partition_id,
        terminal_reason: consult.terminal_reason.as_deref().map(Cow::Borrowed),
        created_at: consult.created_at,
        updated_at: consult.updated_at,
        question_preview: truncate_wire_preview(question, ConsultListRecord::PREVIEW_CHARS).into(),
        panel_json: observation.panel_json.as_deref().map(Cow::Borrowed),
        panel_shortfall_json: observation
            .panel_shortfall_json
            .as_deref()
            .map(Cow::Borrowed),
        plan_view: observation.plan_view.as_ref().map(Cow::Borrowed),
        synthesis_json: observation.synthesis_json.as_deref().map(Cow::Borrowed),
        evidence_count: observation.evidence_count,
        verdict_count: observation.verdict_count,
    }))
}

fn render_consult_list_row(observation: &ConsultListRecord<'_>) -> Value {
    // The stored kind is only the creation default until classify completes: rendering
    // it verbatim on a pre-classify consult reads as a classification verdict,
    // so a caller would report a spec call as "classified as verdict". Before classification the
    // honest kind is unclassified.
    let kind_token = if observation.phase == LifecyclePhase::Classify {
        "unclassified"
    } else {
        observation.kind.token()
    };
    let mut row = json!({
        "consultId": observation.consult_id,
        "kind": kind_token,
        "role": observation.role.token(),
        "phase": observation.phase.token(),
        "callerSession": observation.caller_session,
        "class": observation
            .plan_view
            .as_ref()
            .map(|view| view.consult_class().canonical_name().to_ascii_lowercase())
            .unwrap_or_else(|| "evaluate".to_string()),
        "questionPreview": observation.question_preview,
        "startedAtMs": observation.created_at,
        "memberRoutes": panel_route_keys(observation.panel_json.as_deref()),
        "sentinels": synthesis_sentinels(observation.synthesis_json.as_deref()),
        "evidenceCount": observation.evidence_count,
        "verdictCount": observation.verdict_count,
        "ordinal": observation.ordinal,
    });
    if observation.role == ConsultRole::PartitionParent {
        if let Some(result) = observation
            .synthesis_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        {
            row["verdictCount"] = json!(result["partitions"]
                .as_array()
                .map(|partitions| partitions
                    .iter()
                    .filter(|partition| partition_has_material(partition))
                    .count())
                .unwrap_or(0));
        }
    }
    if let Some(seating) = observation.plan_view.as_ref().and_then(|view| {
        view.executed_plan().and_then(|plan| {
            panel_seating_from_plan_and_round(
                plan,
                observation.panel_json.as_deref(),
                observation.panel_shortfall_json.as_deref(),
            )
        })
    }) {
        row["panelSeating"] = json!(seating);
    }
    if let Some(parent_id) = observation.parent_consult_id.as_deref() {
        row["parentConsultId"] = json!(parent_id);
    }
    if let Some(partition_id) = observation.partition_id {
        row["partitionId"] = json!(partition_id);
    }
    if let Some(reason) = observation.terminal_reason.as_deref() {
        row["terminalReason"] = json!(reason);
    }
    if observation.phase.is_terminal() {
        row["finishedAtMs"] = json!(observation.updated_at);
    }
    render_failure_value(&row)
}

/// One consult as the Athena list needs it. A failed consult's
/// terminal reason travels as `failureReason` so the list line shows it once,
/// shortened, after the state instead of whole inside it.
pub fn consult_glance_row(consult: &ConsultRecord) -> Value {
    // Before classification completes, the stored kind is still the default it was
    // created with, not a classification result; see
    // `consult_list_row`.
    let kind_token = if consult.phase == LifecyclePhase::Classify {
        "unclassified"
    } else {
        consult.kind.token()
    };
    let mut row = json!({
        "consultId": consult.consult_id,
        "kind": kind_token,
        "phase": consult.phase.token(),
        "startedAtMs": consult.created_at,
    });
    if let Some(reason) = consult.terminal_reason.as_deref() {
        if consult.phase == LifecyclePhase::Failed {
            row["failureReason"] = json!(reason);
        } else {
            row["terminalReason"] = json!(reason);
        }
    }
    render_failure_value(&row)
}

pub fn consult_attempt_row(attempt: &LlmAttemptRecord, project_root: &str) -> Value {
    let model = attempt_model_value(attempt);
    let mut row = json!({
        "attemptId": attempt.attempt_id,
        "phase": attempt.phase.token(),
        "round": attempt.round,
        "subjectKey": attempt.subject_key,
        "state": attempt.state.token(),
        // The WIRE session string: broca's lineage is keyed by the bind identity's
        // wrapped form, so a reader must be handed exactly what session.read expects
        // (the local form returned an empty lineage in the Swift app's transcripts).
        "sessionId": gather_wire_session(&attempt.session_id),
        "projectRoot": project_root,
        "model": model,
        "startedAtMs": attempt.sent_at.unwrap_or(attempt.created_at),
    });
    // The spec ruling application pass runs in the fanout phase but is an
    // aggregator leg, not a panel seat; name it so readers do not count it as one.
    if attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT {
        row["leg"] = json!("ruling_application");
    }
    // Likewise the targeted gather between rounds runs in fanout but is a gather.
    if attempt.subject_key == crate::spec::SPEC_EVIDENCE_REGATHER_SUBJECT {
        row["leg"] = json!("evidence_regather");
    }
    if let Some(settled) = attempt.settled_at {
        row["settledAtMs"] = json!(settled);
    }
    if let Some(error) = attempt.error_json.as_deref() {
        row["errorJson"] = render_failure_value(&camelize_json_keys(parsed_json(error)));
    }
    if let Some(mut repair) = attempt_reply_repair_marker(attempt) {
        if let Some(repair) = repair.as_object_mut() {
            repair.remove("request");
            repair.remove("originalUsage");
        }
        row["replyRepair"] = repair;
    }
    if attempt.state == LlmAttemptState::Prepared {
        if let Some(wait) = prefrontal_base::routing_wait::RoutingWait::from_error_json(
            attempt.error_json.as_deref(),
        ) {
            row["routingWait"] = json!(wait.message());
            row["retryAtMs"] = json!(wait.retry_at);
            row["refusalCode"] = json!(wait.reason);
        }
    }
    if let Some(status) = attempt.late_recovery_status.as_deref() {
        row["lateRecovery"] = json!(status);
    }
    // Per-attempt usage includes its repair turn, when sent. Absent = unmeasured
    // (the provider reported nothing), distinct from a present all-zero row.
    if let Some(usage) = stored_attempt_usage(attempt) {
        row["usage"] = camelize_json_keys(usage.as_json_value());
    }
    row
}

pub fn consult_verdict_row(verdict: &prefrontal_core::consult::MemberVerdictRecord) -> Value {
    let value = serde_json::from_str::<Value>(&verdict.verdict_json).unwrap_or(Value::Null);
    let preview = value
        .get("narrative")
        .and_then(Value::as_str)
        .unwrap_or(&verdict.verdict_json);
    json!({
        "memberKey": verdict.member_key,
        "round": verdict.round,
        "basedOn": value.get("based_on").cloned().unwrap_or_else(|| json!(verdict.based_on)),
        "verdictStatus": value.get("verdict_status").cloned().unwrap_or(Value::Null),
        "claimCount": value.get("claims").and_then(Value::as_array).map(Vec::len).unwrap_or(0),
        "verdictPreview": truncate_wire_preview(preview, 500),
    })
}

pub fn consult_synthesis_detail(
    synthesis: Option<&prefrontal_core::consult::SynthesisResultRecord>,
) -> Value {
    let Some(synthesis) = synthesis else {
        return json!({ "present": false, "mechanical": false, "sentinels": [], "resultPreview": "" });
    };
    json!({
        "present": true,
        "mechanical": synthesis.mechanical,
        "sentinels": synthesis_sentinels(Some(&synthesis.result_json)),
        "resultPreview": truncate_wire_preview(&synthesis.result_json, 500),
    })
}
