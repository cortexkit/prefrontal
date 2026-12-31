//! Consult attempt reply harvesting and repair.

use super::*;
use crate::consult::reply_contracts::validated_classifier_class;
use crate::consult::send_stop::turn_identity;
use crate::seat_record::{merge, SeatRecordTool};
use cortexkit_role_llm_runner::structured_output::Mode;
use prefrontal_base::llm_runner_consumer::provider_message::{
    is_runner_resume_refusal, FROZEN_RENDER_CONFIG_DRIFT,
};
use prefrontal_base::llm_runner_consumer::{LlmRunnerConsumerError, LlmRunnerRunResult};
use prefrontal_base::structured_output::RunReport;
use prefrontal_base::task_lifecycle::runner_wait::{RunnerRecovery, OUTAGE_FAILURE};
use prefrontal_core_store::AlfonsoCoreStore;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TerminalConsultHarvest {
    Handled,
    FinalWithoutReply,
    RefusedFinal,
    Inconclusive,
}

impl From<bool> for TerminalConsultHarvest {
    fn from(handled: bool) -> Self {
        if handled {
            Self::Handled
        } else {
            Self::Inconclusive
        }
    }
}

/// A short message for the attempt's own session, under the policy its first send froze.
/// It is new content, so it drops the first send's key and expiry, and the session already
/// has the system text and tools.
pub(crate) fn same_session_payload(frozen: &str, prompt: &str) -> Result<Value, String> {
    let mut payload: Value = serde_json::from_str(frozen).map_err(|error| error.to_string())?;
    let fields = payload
        .as_object_mut()
        .ok_or("attempt payload is not an object")?;
    for key in [
        "send_id",
        "dedupe_key",
        "expires_at_ms",
        "system",
        "tools",
        "prompt_blocks",
        "tool_plan",
        "plan",
        prefrontal_base::structured_output::FROZEN_CONTRACT_KEY,
    ] {
        fields.remove(key);
    }
    payload["prompt"] = json!(prompt);
    Ok(payload)
}

impl CampaignService {
    /// Harvest a classify reply. A valid plan records the real classification; an
    /// invalid reply on a non-final attempt settles as failed WITHOUT banking the
    /// conservative default (classify_attempt is first-write-wins per consult, so a
    /// default written early permanently blocks a valid retry from landing). The
    /// default is recorded only on the final attempt.
    pub async fn harvest_classify_reply(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: Option<&str>,
        accepts_omitted_panel_size: bool,
        now: i64,
    ) -> ClassifyHarvest {
        if let Some(mut plan) = text.and_then(parse_consult_json) {
            let panel_size_ok = accepts_omitted_panel_size
                || plan
                    .get("panel_spec")
                    .or_else(|| plan.get("panelSpec"))
                    .and_then(|panel| panel.get("size"))
                    .is_some();
            if let Some(class) = validated_classifier_class(&plan).filter(|_| panel_size_ok) {
                plan["class"] = Value::String(class);
                return ClassifyHarvest::Settled(
                    ports
                        .store()
                        .record_classify_result(
                            &attempt.attempt_id,
                            Some(&plan.to_string()),
                            None,
                            false,
                            now,
                        )
                        .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(()))),
                );
            }
        }
        if attempt.attempt_n < 3 {
            if text.is_some_and(|reply| !reply.trim().is_empty()) {
                // A schema-invalid classifier reply is a definitive model failure.
                // Reject it so the classify driver can reroute at the next strike.
                // Leaving the attempt sent would enter the cancel ladder, which
                // replaces Classify at the same strike with the same frozen payload.
                let error = json!({ "code": "classifier_output_invalid" }).to_string();
                return ClassifyHarvest::Settled(
                    ports
                        .store()
                        .reject_llm_attempt_reply(&attempt.attempt_id, &error, text, now)
                        .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(_))),
                );
            }
            // No-output, unqueryable, or interrupted runs return Settled(false)
            // so the cancel ladder can replace Classify at the same strike.
            return ClassifyHarvest::Settled(false);
        }
        // The final strike banks the conservative default so the consult can leave
        // classify. Its failure record says why: a run that produced no reply failed
        // at the provider, so it is banked as a provider failure carrying the error
        // the terminal harvest recorded on the attempt, not as invalid output.
        let failure = if text.is_some_and(|reply| !reply.trim().is_empty()) {
            json!({ "code": "classifier_output_invalid" })
        } else {
            let attempt_error = ports
                .store()
                .get_llm_attempt(&attempt.attempt_id)
                .ok()
                .flatten()
                .and_then(|current| current.error_json)
                .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                .unwrap_or(Value::Null);
            json!({ "code": "classifier_provider_failed", "attempt_error": attempt_error })
        };
        ClassifyHarvest::Settled(
            ports
                .store()
                .record_classify_result(
                    &attempt.attempt_id,
                    None,
                    Some(&failure.to_string()),
                    true,
                    now,
                )
                .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(()))),
        )
    }

    /// Fail a consult or spec attempt whose provider refused its input, recording
    /// `provider_refused` with the provider named and the text the run left. That text is
    /// kept for forensics and labelled with what it is (the model's reasoning, when the run
    /// left no answer), so it is not read as a reply. Returns whether this call settled it.
    pub fn settle_provider_refused_consult_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        text: Option<&str>,
        text_is_reasoning: bool,
        finish_reason: &str,
        now: i64,
    ) -> bool {
        let route_key = frozen_attempt_route_key(attempt);
        let provider = route_key
            .as_deref()
            .and_then(|route| route.split_once('/'))
            .map_or("", |(provider, _)| provider);
        let mut error = json!({
            "code": prefrontal_base::llm_runner_consumer::PROVIDER_REFUSED,
            "detail": prefrontal_base::llm_runner_consumer::provider_refusal_reason(provider),
            "final_step_finish_reason": finish_reason,
            "route_key": route_key,
        });
        if text.is_some_and(|text| !text.trim().is_empty()) {
            error[crate::consult::harvest::REJECTED_TEXT_KIND_KEY] = json!(if text_is_reasoning {
                "reasoning"
            } else {
                "answer"
            });
        }
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] consult attempt {} refused by its provider ({}): failing it as provider_refused, never resent to the same model",
            attempt.attempt_id,
            route_key.as_deref().unwrap_or("route unknown")
        );
        let settled = ports
            .store()
            .reject_llm_attempt_reply(&attempt.attempt_id, &error.to_string(), text, now)
            .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(_)));
        if settled {
            if let Some(consult) = ports
                .store()
                .get_consult(&attempt.consult_id)
                .ok()
                .flatten()
            {
                ports.rearm_recovery(crate::consult::harvest::consult_attempt_reply_rearm_site(
                    consult.kind,
                ));
            }
            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
        }
        settled
    }

    /// Refuse a seat or merge reply whose `submit_result` input failed Broca's schema
    /// validation, without decoding it. The refusal is recorded under the phase's own
    /// reply-refusal code (so the retry ladder and the decode-refusal park treat it like
    /// any reply the decoder refused) with a detail naming the validation failure and
    /// Broca's errors; the successor's prompt repeats them so the model can fix the shape.
    pub fn reject_invalid_structured_submission(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        consult_kind: Option<ConsultKind>,
        invalid: &prefrontal_base::structured_output::InvalidSubmission,
        now: i64,
    ) -> bool {
        if attempt.phase == ConsultPhase::Fanout {
            let tool = match consult_kind {
                Some(ConsultKind::Verdict) => Some(SeatRecordTool::Claim),
                Some(ConsultKind::Spec) => Some(SeatRecordTool::Finding),
                _ => None,
            };
            if tool.is_some_and(|tool| {
                merge::close_for_reply(ports.store(), attempt, tool, now).is_none()
            }) {
                return false;
            }
        }
        let code = match attempt.phase {
            ConsultPhase::Merge => "aggregator_reply_schema",
            ConsultPhase::Fanout if consult_kind == Some(ConsultKind::Spec) => {
                "member_reply_schema"
            }
            ConsultPhase::Fanout => "member_verdict_invalid_shape",
            _ => "structured_output_validation_failed",
        };
        let error = invalid.attempt_error(code).to_string();
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] consult reply refused attempt_id={} code={code} detail_bytes={}",
            attempt.attempt_id, invalid.detail.len()
        );
        match ports.store().reject_llm_attempt_reply(
            &attempt.attempt_id,
            &error,
            invalid.value_text.as_deref(),
            now,
        ) {
            Ok(FenceOutcome::Applied(_)) => true,
            Ok(FenceOutcome::Lost) | Err(_) => {
                let _ = ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &error, now);
                false
            }
        }
    }

    /// Record one contract-carrying consult run on `observe_runs` (kind `oneshot`, keyed by
    /// the run id), with the same `structuredOutput` detail the one-shot contracts record:
    /// Broca's enforcement, its validation, and whether the reply decodes. `harvestedFrom`
    /// says whether the reply came from `structured_output.value` or the final text. The
    /// first harvest of a run writes the row; a later pass over the same run changes nothing.
    #[allow(clippy::too_many_arguments)]
    pub fn record_consult_contract_run(
        store: &AlfonsoCoreStore,
        attempt: &LlmAttemptRecord,
        root: &Path,
        run_id: &str,
        contract: &prefrontal_base::structured_output::OneshotContract,
        report: Option<&prefrontal_base::structured_output::RunReport>,
        reply: Option<&str>,
        harvested_from: &str,
        now: i64,
    ) {
        let mut structured =
            prefrontal_base::structured_output::observation_detail(contract, report, reply);
        structured["harvestedFrom"] = json!(harvested_from);
        if let Some(marker) = attempt_reply_repair_marker(attempt) {
            structured["replyRepair"] = json!({"sendId":marker["sendId"], "nudgedAt":marker["claimedAt"], "firstRefusal":marker["firstRefusal"], "secondRefusal":marker["secondRefusal"]});
        }
        if contract.mode() == cortexkit_role_llm_runner::structured_output::Mode::SubmitTool {
            structured["declarationSource"] = json!(
                prefrontal_base::structured_output::declaration_source(report, contract.mode())
            );
        }
        let detail = json!({
            "attemptId": attempt.attempt_id,
            "consultId": attempt.consult_id,
            "phase": attempt.phase.token(),
            "subject": attempt.subject_key,
            "structuredOutput": structured,
        });
        let model = {
            let model = attempt_model_value(attempt);
            let provider = model
                .get("providerID")
                .or_else(|| model.get("provider"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let id = model
                .get("modelID")
                .or_else(|| model.get("model"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            format!("{provider}/{id}")
        };
        let started_at = attempt_reply_repair_marker(attempt)
            .filter(|marker| marker["originalRunId"] != run_id)
            .and_then(|marker| marker["claimedAt"].as_i64())
            .unwrap_or_else(|| attempt.sent_at.unwrap_or(attempt.created_at));
        let project = store
            .consult_caller_project_id(&attempt.consult_id)
            .unwrap_or_else(|error| {
                tracing::warn!(consult_id = %attempt.consult_id, %error, "could not read the project for consult run attribution");
                None
            });
        let written = store
            .start_observe_run_with_attribution(
                "oneshot",
                run_id,
                &attempt.session_id,
                &root.to_string_lossy(),
                &model,
                started_at,
                project.as_deref(),
                None,
            )
            .and_then(|()| {
                store.finish_observe_run(
                    "oneshot",
                    run_id,
                    if reply.is_some() { "ok" } else { "failed" },
                    now,
                    &detail.to_string(),
                )
            });
        if let Err(error) = written {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: could not record the contract run {run_id} of consult attempt {}: {error}",
                attempt.attempt_id
            );
        }
    }

    async fn consult_attempt_saved_or_live_run_result(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        scripted: bool,
        attempt: &LlmAttemptRecord,
        run: &str,
    ) -> Result<Option<LlmRunnerRunResult>, LlmRunnerConsumerError> {
        let cached = ports
            .store()
            .get_llm_attempt(&attempt.attempt_id)
            .ok()
            .flatten()
            .and_then(|current| current.registry_context_json)
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
            .and_then(|context| {
                serde_json::from_value::<prefrontal_base::llm_runner_consumer::LlmRunnerRunResult>(
                    context["pauseResume"]["completedRunResult"].clone(),
                )
                .ok()
            })
            .filter(|result| result.run_id == run);
        if let Some(result) = cached {
            return Ok(Some(result));
        }
        let scope = repository_session::stored_selector(ports.store(), &attempt.session_id)?;
        self.read_consult_attempt_run_result(
            root,
            consumer,
            scripted,
            &attempt.session_id,
            run,
            scope.as_ref(),
        )
        .await
    }

    /// Broca's `run.result` for one consult attempt's run. The inner `None` means a
    /// lookup error left no result available to this harvest. The outer `None` means this
    /// path does not apply: under a consult probe script with no recorded result for
    /// the run, the harvest reads the scripted page as it does for every other attempt.
    pub async fn consult_attempt_run_result(
        &self,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        scripted: bool,
        session_id: &str,
        run_id: &str,
    ) -> Option<Option<LlmRunnerRunResult>> {
        match self
            .read_consult_attempt_run_result(root, consumer, scripted, session_id, run_id, None)
            .await
        {
            Ok(result) => result.map(Some),
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: run.result for consult run {run_id} in {session_id} failed: {error}");
                Some(None)
            }
        }
    }

    async fn read_consult_attempt_run_result(
        &self,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        scripted: bool,
        session_id: &str,
        run_id: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<Option<LlmRunnerRunResult>, LlmRunnerConsumerError> {
        if scripted {
            #[cfg(any(test, feature = "test-support"))]
            let recorded = if prefrontal_base::test_mode::active() {
                self.consult_run_results_script
                    .lock()
                    .expect("consult run results script poisoned")
                    .get(run_id)
                    .cloned()
            } else {
                None
            };
            #[cfg(not(any(test, feature = "test-support")))]
            let recorded: Option<
                prefrontal_base::llm_runner_consumer::LlmRunnerRunResult,
            > = None;
            return Ok(recorded);
        }
        consumer
            .expect("live harvest requires a runner consumer")
            .run_result_in(root, session_id, run_id, scope)
            .await
            .map(Some)
    }

    pub async fn harvest_terminal_consult_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        now: i64,
    ) -> bool {
        Box::pin(self.harvest_terminal_consult_attempt_with_status(
            ports.clone(),
            attempt,
            root,
            consumer,
            None,
            now,
        ))
        .await
    }

    /// Check content before any phase-specific rejection can discard a long run.
    /// Store or ledger failures are not model mistakes and never ask for a rewrite.
    pub fn consult_reply_content_refusal(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        kind: ConsultKind,
        text: &str,
        text_is_reasoning: bool,
    ) -> Option<ReplyRepairRefusal> {
        if text_is_reasoning
            && matches!(kind, ConsultKind::Verdict | ConsultKind::Spec)
            && attempt.phase == ConsultPhase::Fanout
            && member_slot(&attempt.subject_key).is_some()
        {
            return Some(ReplyRepairRefusal::text(
                "member_reply_unparseable",
                "the run produced reasoning, not an answer",
            ));
        }
        if crate::spec::is_spec_evidence_regather(kind, attempt.phase, &attempt.subject_key) {
            return parse_gather_final_output_with_repairs(text)
                .err()
                .map(|error| ReplyRepairRefusal::text("gather_output_invalid", error));
        }
        if kind == ConsultKind::Spec
            && matches!(attempt.phase, ConsultPhase::Merge | ConsultPhase::Fanout)
            && (attempt.phase == ConsultPhase::Merge
                || attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT)
        {
            if attempt.subject_key == SPEC_MINT_ONLY_AGGREGATOR_SUBJECT {
                let Some(value) = parse_consult_json(text).filter(Value::is_object) else {
                    return Some(ReplyRepairRefusal::text(
                        "aggregator_reply_unparseable",
                        "the only aggregator leg returned no JSON object",
                    ));
                };
                return required_slice_plan_reply_refusal(attempt, &value);
            }
            let corrected;
            let text = if let Some(predecessor) = self
                .spec_chair_supply_correction_predecessor(ports, attempt)
                .ok()?
            {
                if !predecessor
                    .rejected_text
                    .as_deref()
                    .and_then(|text| decode_spec_merge_reply_json(text).ok())
                    .is_some_and(|reply| reply["convergence_assessment"].is_object())
                {
                    return None;
                }
                match spec_merge_chair_supply_correction(&predecessor, text) {
                    Ok(value) => {
                        corrected = value;
                        corrected.as_str()
                    }
                    Err(error) => {
                        return Some(ReplyRepairRefusal::text(
                            SPEC_CHAIR_SUPPLY_CORRECTION_INVALID_CODE,
                            error,
                        ))
                    }
                }
            } else {
                text
            };
            let value = match decode_spec_merge_reply_json(text) {
                Ok(value) => value,
                Err(error) => {
                    return Some(ReplyRepairRefusal::text(
                        "aggregator_reply_unparseable",
                        format!("aggregator reply is not one JSON object: {error}"),
                    ))
                }
            };
            let reply: SpecAggregatorReply = match serde_json::from_value(value.clone()) {
                Ok(reply) => reply,
                Err(error) => {
                    return Some(ReplyRepairRefusal::text(
                        "aggregator_reply_schema",
                        format!(
                            "{error}; actual reply top-level shape: {}",
                            json_top_level_shape(&value)
                        ),
                    ))
                }
            };
            if let Err(error) = reply.validate() {
                return Some(ReplyRepairRefusal::text("aggregator_reply_invalid", error));
            }
            if attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT {
                let campaign = ports.store().get_campaign(&attempt.consult_id).ok()??;
                let document = stored_spec_document(&campaign).ok()?;
                let plan = self
                    .spec_refire_application_plan(ports, &campaign, &document)
                    .ok()?;
                return reply
                    .validate_ruling_dispositions(&plan.ordinary_ids)
                    .err()
                    .map(|error| ReplyRepairRefusal::text("aggregator_reply_schema", error));
            }
            if let Err(error) =
                parse_owner_loop_assessment_shape(reply.convergence_assessment.as_ref())
            {
                return Some(ReplyRepairRefusal::text("aggregator_assessment_reask",
                    format!("Your reply was not accepted because its convergence_assessment is not in the required shape: {error}. The rest of your merge stands. Send the same reply again with only convergence_assessment corrected; its `read` is one non-empty paragraph with no blank lines. Do not redo the merge.")));
            }
            let campaign = ports.store().get_campaign(&attempt.consult_id).ok()??;
            let decisions = ports
                .store()
                .list_spec_decisions(&attempt.consult_id)
                .ok()?;
            let rulings = campaign_normative_rulings(&campaign, &decisions).ok()?;
            let guidance_ids = pending_owner_guidance_rulings(&rulings, attempt.round)
                .iter()
                .map(|ruling| ruling.id.clone())
                .collect::<Vec<_>>();
            return reply
                .validate_ruling_dispositions(&guidance_ids)
                .err()
                .map(|error| ReplyRepairRefusal::text("aggregator_reply_schema", error));
        }
        match (kind, attempt.phase) {
            (_, ConsultPhase::Classify) => {
                let accepts_omitted_panel_size = ports
                    .store()
                    .get_consult(&attempt.consult_id)
                    .ok()??
                    .effective_config_json
                    .is_some();
                (!parse_consult_json(text).is_some_and(|value| {
                    validate_classified_plan(&value)
                        && (accepts_omitted_panel_size
                            || value
                                .get("panel_spec")
                                .or_else(|| value.get("panelSpec"))
                                .and_then(|panel| panel.get("size"))
                                .is_some())
                }))
                .then(|| {
                    ReplyRepairRefusal::text(
                        "classifier_output_invalid",
                        "classifier_output_invalid",
                    )
                })
            }
            (ConsultKind::Spec, ConsultPhase::Synthesize)
                if attempt.subject_key == SPEC_SLICE_PLAN_REASK_SUBJECT =>
            {
                let Some(value) = parse_consult_json(text) else {
                    return Some(ReplyRepairRefusal::text(
                        SLICE_PLAN_ABSENT,
                        format!("slice-plan re-ask was not JSON ({} bytes)", text.len()),
                    ));
                };
                required_slice_plan_reply_refusal(attempt, &value)
            }
            (_, ConsultPhase::Gather) => parse_gather_final_output_with_repairs(text)
                .err()
                .map(|error| ReplyRepairRefusal::text("gather_output_invalid", error)),
            (ConsultKind::Verdict, ConsultPhase::Merge) => {
                parse_gather_final_output_with_repairs(text)
                    .err()
                    .map(|error| {
                        ReplyRepairRefusal::text(
                            "merge_output_unparseable",
                            format!(
                        "merge reply was not the final-output shape ({} bytes): {error}; head: {}",
                        text.len(),
                        text.chars().take(400).collect::<String>()
                    ),
                        )
                    })
            }
            (ConsultKind::Verdict, ConsultPhase::Synthesize) => {
                let Some(narrative) = parse_consult_json(text) else {
                    return Some(ReplyRepairRefusal::text(
                        "synthesizer_output_unparseable",
                        format!(
                            "synthesize reply was not JSON ({} bytes); head: {}",
                            text.len(),
                            text.chars().take(400).collect::<String>()
                        ),
                    ));
                };
                let frozen: Value =
                    serde_json::from_str(attempt.registry_context_json.as_deref()?).ok()?;
                merge_aggregator_narrative(&frozen, &narrative)
                    .err()
                    .map(|error| ReplyRepairRefusal::text("synthesizer_output_invalid", error))
            }
            (ConsultKind::Verdict, ConsultPhase::Fanout)
                if member_slot(&attempt.subject_key).is_some() =>
            {
                let Some(verdict) = parse_consult_json(text) else {
                    return Some(ReplyRepairRefusal::text(
                        "member_reply_unparseable",
                        "verdict member reply contains no JSON object",
                    ));
                };
                if !validate_member_verdict(&verdict) {
                    return Some(ReplyRepairRefusal::text(
                        "member_verdict_invalid_shape",
                        "verdict member reply is not a member verdict (status, claims, requests)",
                    ));
                }
                let basis = ports
                    .store()
                    .panel_round_evidence_watermark(&attempt.consult_id, attempt.round)
                    .ok()??;
                let evidence = ports
                    .store()
                    .list_consult_evidence_statuses(&attempt.consult_id, basis)
                    .ok()?;
                normalize_member_verdict(
                    verdict,
                    attempt,
                    basis,
                    &evidence,
                    attempt_flag(attempt, "forced_final"),
                )
                .err()
                .map(|error| ReplyRepairRefusal::text("member_verdict_not_normalizable", error))
            }
            (ConsultKind::Spec, ConsultPhase::Fanout)
                if member_slot(&attempt.subject_key).is_some() =>
            {
                let Some(value) = parse_consult_json(text) else {
                    return Some(ReplyRepairRefusal::text(
                        "member_reply_unparseable",
                        "spec member reply contains no JSON object",
                    ));
                };
                let mut reply: SpecMemberReply = match serde_json::from_value(value.clone()) {
                    Ok(reply) => reply,
                    Err(error) => {
                        return Some(ReplyRepairRefusal::text(
                            "member_reply_schema",
                            format!(
                                "{error}; actual reply top-level shape: {}",
                                json_top_level_shape(&value)
                            ),
                        ))
                    }
                };
                for finding in &mut reply.findings {
                    finding.stamp_missing_detail(&attempt.subject_key);
                }
                reply
                    .validate()
                    .err()
                    .map(|error| ReplyRepairRefusal::text("member_reply_invalid", error))
            }
            _ => None,
        }
    }

    /// Retain the interrupted session's history and frozen send policy for one turn.
    pub async fn continue_interrupted_consult_attempt(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        original_run_id: &str,
        original_usage: Option<&prefrontal_base::llm_runner_consumer::BrocaUsage>,
        snapshot: Option<&LlmRunnerReadSnapshot>,
        now: i64,
    ) -> Result<bool, String> {
        if self.consult_is_paused(ports, &attempt.consult_id) {
            return Ok(true);
        }
        if attempt_runner_continuation_marker(attempt).is_some() {
            return Ok(false);
        }
        // A successful read proves the interrupted session still has its history.
        if snapshot.is_none() {
            let consumer = consumer.ok_or("interrupted attempt has no session snapshot")?;
            let scope = repository_session::stored_selector(ports.store(), &attempt.session_id)
                .map_err(|error| error.to_string())?;
            match consumer
                .read_snapshot_in(root, &attempt.session_id, scope.as_ref())
                .await
            {
                Ok(_) => {}
                Err(error) if run_status_error_shows_session_gone(&error) => return Ok(false),
                Err(error) => return Err(error.to_string()),
            }
        }
        // The model reads this with its own history above, so it names only what
        // happened and what to do next.
        let prompt = "Your previous turn was cut off by a restart before it finished. Your work so far is above. Continue from where you stopped and finish your answer. Don't repeat work you've already done.";
        let send_id = format!("{}-runner-continue", attempt.send_id);
        let payload = same_session_payload(&attempt.send_payload_json, prompt)?;
        let request = prefrontal_base::llm_runner_consumer::inherited_send_request(
            &attempt.session_id,
            &send_id,
            payload,
        )
        .map_err(|e| e.to_string())?;
        let scope = if consumer.is_some() {
            self.consult_attempt_scope_ready(ports, root, attempt)
                .await
                .map_err(|e| e.to_string())?
        } else {
            None
        };
        let request = if let Some(consumer) = consumer {
            consumer
                .prepare_raw_send_in(root, &attempt.session_id, scope.as_ref(), request)
                .await
                .map_err(|e| e.to_string())?
        } else {
            request
        };
        let marker = json!({
            "attemptId": attempt.attempt_id, "sendId": send_id,
            "originalRunId": original_run_id, "claimedAt": now,
            "continuationSeq": consult_active_turn_marker(attempt).map(|(_,marker)|marker["continuationSeq"].as_u64().unwrap_or(0)+1).unwrap_or(1),
            "originalUsage": original_usage,
            "request": prefrontal_base::llm_runner_consumer::RecordedSend {
                send_id, request: request.into(), project_root: Some(root.to_owned()),
                scope: scope.as_ref().map(prefrontal_base::llm_runner_consumer::RecordedScope::capture),
            },
        });
        if !ports
            .store()
            .claim_llm_attempt_runner_continuation(&attempt.attempt_id, &marker.to_string(), now)
            .map_err(|e| e.to_string())?
        {
            return Ok(ports
                .store()
                .get_llm_attempt(&attempt.attempt_id)
                .map_err(|e| e.to_string())?
                .as_ref()
                .and_then(attempt_runner_continuation_marker)
                .is_some());
        }
        if let Some(consumer) = consumer {
            let claimed = ports
                .store()
                .get_llm_attempt(&attempt.attempt_id)
                .map_err(|e| e.to_string())?
                .ok_or("claimed attempt disappeared")?;
            // Follow the durable request even when its first receipt is lost.
            if let Err(error) = self
                .follow_consult_attempt(ports, root, consumer, &claimed)
                .await
            {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: runner continuation {} awaiting delivery: {error}", attempt.attempt_id);
            }
        }
        Ok(true)
    }

    /// Save a single recovery turn before dispatch. Keeping the request on the
    /// sent attempt lets both the event path and restart recovery follow its run.
    pub async fn repair_consult_reply(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        original_run_id: &str,
        original_usage: Option<&prefrontal_base::llm_runner_consumer::BrocaUsage>,
        refusal: &ReplyRepairRefusal,
        now: i64,
    ) -> Result<bool, String> {
        if self.consult_is_paused(ports, &attempt.consult_id) {
            return Ok(true);
        }
        if attempt_reply_repair_marker(attempt).is_some() {
            return Ok(false);
        }
        let frozen: Value =
            serde_json::from_str(&attempt.send_payload_json).map_err(|e| e.to_string())?;
        let send_id = format!("{}-reply-repair", attempt.send_id);
        // Broca reserves submit_result for submit_tool; the contract's name labels
        // the schema and does not rename the tool.
        let prompt = refusal.prompt();
        let mut payload = frozen.clone();
        for key in [
            "send_id",
            "dedupe_key",
            "expires_at_ms",
            "system",
            "tools",
            "prompt_blocks",
            "tool_plan",
            "plan",
            prefrontal_base::structured_output::FROZEN_CONTRACT_KEY,
        ] {
            payload
                .as_object_mut()
                .ok_or("attempt payload is not an object")?
                .remove(key);
        }
        payload["prompt"] = json!(prompt);
        let request = prefrontal_base::llm_runner_consumer::inherited_send_request(
            &attempt.session_id,
            &send_id,
            payload,
        )
        .map_err(|e| e.to_string())?;
        let scope = if consumer.is_some() {
            self.consult_attempt_scope_ready(ports, root, attempt)
                .await
                .map_err(|e| e.to_string())?
        } else {
            None
        };
        let request = if let Some(consumer) = consumer {
            consumer
                .prepare_raw_send_in(root, &attempt.session_id, scope.as_ref(), request)
                .await
                .map_err(|e| e.to_string())?
        } else {
            request
        };
        let recorded = prefrontal_base::llm_runner_consumer::RecordedSend {
            send_id: send_id.clone(),
            request: request.into(),
            project_root: Some(root.to_owned()),
            scope: scope
                .as_ref()
                .map(prefrontal_base::llm_runner_consumer::RecordedScope::capture),
        };
        let marker = json!({
            "attemptId": attempt.attempt_id, "sendId": send_id,
            "originalRunId": original_run_id, "claimedAt": now, "request": recorded,
            "continuationSeq": consult_active_turn_marker(attempt).map(|(_,marker)|marker["continuationSeq"].as_u64().unwrap_or(0)+1).unwrap_or(1),
            "originalUsage": original_usage,
            "firstRefusal": refusal.record(),
        });
        if !ports
            .store()
            .claim_llm_attempt_reply_repair(&attempt.attempt_id, &marker.to_string(), now)
            .map_err(|e| e.to_string())?
        {
            return Ok(ports
                .store()
                .get_llm_attempt(&attempt.attempt_id)
                .map_err(|e| e.to_string())?
                .as_ref()
                .and_then(attempt_reply_repair_marker)
                .is_some());
        }
        eprintln!("[{PREFRONTAL_MODULE_ID}] reply repair attempt_id={} run_id={original_run_id} send_id={send_id} refusal={}: nudged once in the same session", attempt.attempt_id, refusal.code);
        if let Some(consumer) = consumer {
            let mut claimed = attempt.clone();
            let mut context: Value = attempt
                .registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_else(|| json!({}));
            context["replyRepair"] = marker;
            claimed.registry_context_json = Some(context.to_string());
            // A lost receipt is not a failed answer. The saved request is followed
            // under the same send ID on the next pass, including after restart.
            if let Err(error) = self
                .follow_attempt_reply_repair(ports, root, consumer, &claimed)
                .await
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: reply repair {} awaiting delivery: {error}",
                    attempt.attempt_id
                );
            }
        }
        Ok(true)
    }

    pub async fn harvest_terminal_consult_attempt_with_status(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        observed_status: Option<LlmRunnerStatusSnapshot>,
        now: i64,
    ) -> bool {
        self.harvest_terminal_consult_attempt_with_stop_observation(
            ports,
            attempt,
            root,
            consumer,
            observed_status,
            None,
            now,
        )
        .await
            == TerminalConsultHarvest::Handled
    }

    pub(super) async fn harvest_terminal_consult_attempt_with_stop_observation(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        observed_status: Option<LlmRunnerStatusSnapshot>,
        observed_send_run: Option<&str>,
        now: i64,
    ) -> TerminalConsultHarvest {
        use TerminalConsultHarvest::{FinalWithoutReply, Handled, Inconclusive, RefusedFinal};

        // Consult snapshots omit the frozen send body. Event wakeups and canceling
        // passes can supply those lean records, so reload before deciding whether
        // the reply carries a contract; an empty projection is not a text-only send.
        let full_attempt = match ports.store().get_llm_attempt(&attempt.attempt_id) {
            Ok(Some(attempt)) => attempt,
            Ok(None) => return Inconclusive,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not reload consult attempt {} for harvest: {error}", attempt.attempt_id);
                return Inconclusive;
            }
        };
        // Cancel recovery already identified the run by send ID. Reuse that binding
        // only while the reloaded attempt still names the same turn.
        let observed_send_run = observed_send_run.filter(|_| {
            attempt.state == full_attempt.state
                && attempt.session_id == full_attempt.session_id
                && turn_identity(attempt) == turn_identity(&full_attempt)
        });
        let attempt = &full_attempt;
        if self.consult_is_paused(ports.as_ref(), &attempt.consult_id) {
            if self.pause_defers_spec_result(ports.as_ref(), attempt) {
                return Inconclusive;
            }
            let status = match observed_status.as_ref() {
                Some(status) => Some(status.clone()),
                None => self
                    .pause_attempt_status(ports.as_ref(), root, consumer, attempt)
                    .await
                    .ok()
                    .flatten(),
            };
            if !status.is_some_and(|status| {
                matches!(
                    status.state,
                    Some(LlmRunnerLineageRunState::Completed | LlmRunnerLineageRunState::MaxSteps)
                )
            }) {
                return Inconclusive;
            }
        }
        let contract = serde_json::from_str::<Value>(&attempt.send_payload_json)
            .ok()
            .as_ref()
            .and_then(prefrontal_base::structured_output::frozen_contract_id)
            .and_then(crate::consult::reply_contracts::by_id);
        let script = self
            .consult_probe_script
            .lock()
            .expect("consult probe script poisoned")
            .clone();
        let handle_runner_outage = |error: &LlmRunnerConsumerError| match consumer
            .and_then(|consumer| consumer.recovery_for(error))
            .or_else(|| error.daemon_recovery())
        {
            Some(RunnerRecovery::ExpectedBack) => {
                let _ = ports.store().reschedule_llm_attempt(
                    &attempt.attempt_id,
                    now.saturating_add(1_000),
                    now,
                );
                true
            }
            Some(RunnerRecovery::Gone) => {
                let error =
                    json!({"code":"runner_unavailable", "detail":OUTAGE_FAILURE}).to_string();
                if attempt_write_applied(
                    &attempt.attempt_id,
                    "runner is gone",
                    ports
                        .store()
                        .reject_llm_attempt_reply(&attempt.attempt_id, &error, None, now),
                ) {
                    self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                }
                true
            }
            None => false,
        };
        // A reused seat session can hold another round's answer. Resolve this
        // attempt's send before reading the run-bounded result.
        let turn = turn_identity(attempt);
        let mut continuation_refused = false;
        let mut continuation_gone = false;
        let delivered_run = if let Some(run) = observed_send_run {
            Some(run.to_owned())
        } else if let Some(consumer) = consumer {
            let response = self
                .follow_consult_attempt(ports.as_ref(), root, consumer, attempt)
                .await;
            if response.as_ref().is_err_and(&handle_runner_outage) {
                return Handled;
            }
            if attempt.state == LlmAttemptState::Sent {
                if (matches!(&response,
                    Ok(prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered { reason })
                        if reason == cortexkit_role_llm_runner::send::REASON_SPEND_LIMIT_REACHED)
                    || matches!(&response, Err(prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::Module { code, .. })
                        if code == cortexkit_role_llm_runner::errors::SPEND_LIMIT_REACHED))
                    && self.settle_consult_spend_refusal(ports.as_ref(), attempt, now)
                {
                    return Handled;
                }
                if let Some(wait) = response
                    .as_ref()
                    .ok()
                    .and_then(|response| response.spending_wait_not_delivered())
                {
                    self.settle_consult_spending_wait(ports.as_ref(), attempt, wait, now);
                    return Handled;
                }
                let held = match &response {
                    Ok(response) => {
                        self.names_catalog_refusal(response)
                            && self
                                .hold_undelivered_seat_send(
                                    ports.as_ref(),
                                    root,
                                    consumer,
                                    attempt,
                                    now,
                                )
                                .await
                    }
                    Err(error) => self.hold_refused_seat_send(ports.as_ref(), attempt, error),
                };
                if held {
                    return Handled;
                }
            }
            continuation_gone = response
                .as_ref()
                .is_err_and(run_status_error_shows_session_gone);
            let response = response.ok();
            continuation_refused = matches!(
                response,
                Some(
                    prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered { .. }
                )
            );
            let run = response.and_then(|response| response.run_id().map(str::to_owned));
            // Following the send reloads the attempt and can switch to a newly
            // claimed continuation. Don't bank its run under this pass's older turn.
            if run.is_some()
                && !ports
                    .store()
                    .get_llm_attempt(&attempt.attempt_id)
                    .is_ok_and(|current| {
                        current.is_some_and(|current| turn_identity(&current) == turn)
                    })
            {
                return Inconclusive;
            }
            run
        } else {
            script.as_ref().and_then(|script| {
                script
                    .status
                    .run_id
                    .clone()
                    .or(script.read.lineage_state.last_run_id.clone())
            })
        };
        if consumer.is_some() && delivered_run.is_none() {
            if consult_continuation_marker(attempt).is_some()
                && !continuation_refused
                && !continuation_gone
            {
                let _ = ports.store().refresh_llm_attempt(
                    &attempt.attempt_id,
                    now.saturating_add(1_000),
                    now,
                );
                return Handled;
            }
            return Inconclusive;
        }
        if delivered_run.as_deref().is_some_and(|run_id| {
            attempt
                .registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .is_some_and(|context| {
                    let refusal = &context["terminalReplyRefusal"];
                    refusal["sendId"].as_str() == Some(turn.1.as_str())
                        && refusal["runId"].as_str() == Some(run_id)
                })
        }) {
            return RefusedFinal;
        }
        let seat_run_id = if contract.is_some()
            || consult_continuation_marker(attempt).is_some()
            || matches!(attempt.phase, ConsultPhase::Gather | ConsultPhase::Merge)
            || (attempt.phase == ConsultPhase::Fanout
                && (member_slot(&attempt.subject_key).is_some()
                    || attempt.subject_key == crate::spec::SPEC_EVIDENCE_REGATHER_SUBJECT))
        {
            delivered_run.clone()
        } else {
            None
        };
        let is_submit_tool = contract.is_some_and(|contract| contract.mode() == Mode::SubmitTool);
        let is_accepted_submit = |report: &RunReport| {
            is_submit_tool
                && report
                    .mode
                    .as_deref()
                    .is_none_or(|mode| mode == "submit_tool")
                && report.submitted_reply().is_some()
        };
        let observed_submit = seat_run_id.as_deref().is_some_and(|run| {
            observed_status.as_ref().is_some_and(|status| {
                status.run_id.as_deref() == Some(run)
                    && prefrontal_base::llm_runner_consumer::run_state_has_ended(status.state)
                    && status
                        .structured_output
                        .as_ref()
                        .is_some_and(is_accepted_submit)
            })
        });
        let seat_result = match seat_run_id.as_deref() {
            Some(run_id) => match self
                .consult_attempt_saved_or_live_run_result(
                    ports.as_ref(),
                    root,
                    consumer,
                    script.is_some(),
                    attempt,
                    run_id,
                )
                .await
            {
                Ok(result) => result.filter(|result| result.run_id == run_id).map(Some),
                Err(error) if !observed_submit && handle_runner_outage(&error) => return Handled,
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: run.result for consult run {run_id} failed: {error}");
                    Some(None)
                }
            },
            None => None,
        };
        let snapshot = if seat_result.is_some() {
            None
        } else if let Some(script) = script.as_ref() {
            Some(script.read.clone())
        } else {
            let scope = repository_session::stored_selector(ports.store(), &attempt.session_id);
            let read = match scope {
                Ok(scope) => consumer
                .expect("live harvest requires an Broca consumer")
                    .read_snapshot_in(root, &attempt.session_id, scope.as_ref())
                    .await,
                Err(error) => Err(error),
            };
            match read {
                Ok(snapshot) => Some(snapshot),
                Err(error) if handle_runner_outage(&error) => return Handled,
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: terminal consult read failed for {}: {error}",
                        attempt.attempt_id
                    );
                    None
                }
            }
        }
        .filter(|snapshot| {
            delivered_run
                .as_deref()
                .zip(snapshot.lineage_state.last_run_id.as_deref())
                .is_none_or(|(delivered, latest)| delivered == latest)
        });
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] consult harvest attempt_id={} message_count={} lineage_state={:?}",
            attempt.attempt_id,
            snapshot
                .as_ref()
                .map_or(0, |snapshot| snapshot.messages.len()),
            snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.lineage_state.state)
        );
        if let (Some(run_id), Some(result)) = (seat_run_id.as_deref(), seat_result.as_ref()) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] consult seat harvest attempt_id={} run_id={run_id} state={:?} final_message={}",
                attempt.attempt_id,
                result.as_ref().map(|result| result.state),
                result
                    .as_ref()
                    .and_then(|result| result.final_message.as_ref())
                    .map_or_else(|| "none".to_string(), |message| message.mid.clone()),
            );
        }
        // A reused session's latest counters and provider evidence belong only
        // to the run named by that lineage snapshot.
        let own_lineage = snapshot.as_ref().filter(|snapshot| {
            snapshot.lineage_state.last_run_id.as_deref() == delivered_run.as_deref()
        });
        let (reply, mut usage, mut provider_error) = if let Some(result) = seat_result.as_ref() {
            let result = result.as_ref();
            (
                result
                    .and_then(|result| result.final_message.as_ref())
                    .filter(|message| !message.text.trim().is_empty())
                    .map(|message| AssistantReply {
                        text: message.text.clone(),
                        reasoning_only: false,
                    }),
                // run.result carries the run's usage whatever its outcome; reading only
                // run.status (whose usage member Broca may omit) recorded nothing for a
                // seat that failed after spending its whole output budget.
                result.and_then(|result| {
                    prefrontal_base::llm_runner_consumer::broca_usage_from_value(
                        result.usage.as_ref(),
                    )
                }),
                result
                    .and_then(|result| result.error.clone())
                    .filter(|error| !error.is_null()),
            )
        } else {
            snapshot.as_ref().map_or((None, None, None), |snapshot| {
                (
                    latest_assistant_reply(&snapshot.messages),
                    own_lineage.and_then(lineage_usage),
                    own_lineage
                        .and_then(|snapshot| snapshot.lineage_state.error.as_ref())
                        .and_then(|error| serde_json::to_value(error).ok()),
                )
            })
        };
        // Whether the text below is only the model's reasoning (the run left no answer text).
        // A record that keeps the text says so, so nobody reads the thinking as the reply.
        let mut reply_is_reasoning = reply.as_ref().is_some_and(|reply| reply.reasoning_only);
        let mut text = reply.map(|reply| reply.text);
        let mut run_state = match seat_result.as_ref() {
            Some(result) => result.as_ref().map(|result| result.state),
            None => snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.lineage_state.state),
        };
        // The run's own status is required: besides usage and the provider error, it is
        // the only record of the final step's finish reason, which is how a provider refusal
        // shows (the read page reports such a run as completed). Reuse a terminal snapshot
        // from this pass only when it names the delivered run; live or other-run snapshots
        // cannot replace a fresh read of that run.
        let mut final_step_finish_reason = None;
        let own_run_id = delivered_run.unwrap_or_default();
        let mut status_structured_output = None;
        let mut status_without_step = false;
        // The runner returns final values for a terminal run. A completed result
        // without a final message is malformed, even when there is no text.
        let mut final_result_for_stopped_send = observed_send_run.is_some_and(|run| {
            observed_status.as_ref().is_some_and(|status| {
                status.run_id.as_deref() == Some(run)
                    && prefrontal_base::llm_runner_consumer::run_state_has_ended(status.state)
                    && seat_result
                        .as_ref()
                        .and_then(Option::as_ref)
                        .is_some_and(|result| {
                            Some(result.state) == status.state
                                && (result.state != LlmRunnerLineageRunState::Completed
                                    || result.final_message.is_some())
                        })
            })
        });
        let status_error = {
            let status = match observed_status.filter(|status| {
                status.run_id.as_deref() == Some(own_run_id.as_str())
                    && prefrontal_base::llm_runner_consumer::run_state_has_ended(status.state)
            }) {
                Some(status) => Ok(status),
                None if observed_send_run.is_some() => {
                    self.consult_attempt_run_status(
                        ports.as_ref(),
                        root,
                        consumer,
                        script.as_ref(),
                        &attempt.session_id,
                        observed_send_run,
                    )
                    .await
                }
                None => {
                    self.consult_send_status(
                        ports.as_ref(),
                        root,
                        consumer,
                        script.as_ref(),
                        attempt,
                    )
                    .await
                }
            };
            let (status, error) = match status {
                Ok(status) => (Some(status), None),
                Err(error) => (None, Some(error)),
            };
            if let Some(status) = status.filter(|status| {
                own_run_id.is_empty() || status.run_id.as_deref() == Some(own_run_id.as_str())
            }) {
                // A missing live step or last finish is not proof that no model
                // work ran. Broca publishes the completed step count under usage.
                status_without_step = status.state == Some(LlmRunnerLineageRunState::Error)
                    && status.step.is_none()
                    && status.final_step_finish_reason.is_none()
                    && status
                        .usage
                        .as_ref()
                        .and_then(|usage| usage["steps"].as_u64())
                        .or_else(|| {
                            seat_result.as_ref()?.as_ref()?.usage.as_ref()?["steps"].as_u64()
                        })
                        == Some(0);
                status_structured_output = status.structured_output.clone();
                run_state = status.state.or(run_state);
                final_step_finish_reason = status.final_step_finish_reason.clone();
                if usage.is_none() {
                    usage = status
                        .usage
                        .as_ref()
                        .and_then(|value| broca_usage_from_value(Some(value)));
                }
                if provider_error.is_none()
                    || status.error.as_ref().is_some_and(is_runner_resume_refusal)
                {
                    provider_error = status.error;
                }
            }
            error
        };
        let waiting_for_continuation = consult_continuation_marker(attempt).is_some()
            && !prefrontal_base::llm_runner_consumer::run_state_has_ended(run_state)
            && run_state != Some(LlmRunnerLineageRunState::Unknown);
        if let Some(decision) = prefrontal_base::routing_report::attempt_decision(attempt)
            .filter(|_| !own_run_id.is_empty() && !waiting_for_continuation)
        {
            let report_usage = usage.as_ref().and_then(|counters| {
                match prefrontal_base::routing_report::usage(&own_run_id, counters) {
                    Ok(usage) => Some(serde_json::to_string(&usage).expect("usage serializes")),
                    Err(error) => {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist per-run attempt usage: {error}");
                        None
                    }
                }
            });
            match ports.store().routing_report_observe_attempt_run(
                &attempt.attempt_id,
                (turn.0, &turn.1),
                &own_run_id,
                provider_error.as_ref(),
                report_usage
                    .as_deref()
                    .map(|usage| (decision.as_str(), usage)),
                now,
            ) {
                Ok(true) => {}
                Ok(false) => return Inconclusive,
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist consult run observation: {error}");
                    return Inconclusive;
                }
            }
        }
        let result_report = seat_result
            .as_ref()
            .and_then(Option::as_ref)
            .and_then(|result| RunReport::from_status_member(result.structured_output.as_ref()));
        let report = if status_structured_output
            .as_ref()
            .is_some_and(is_accepted_submit)
            && !result_report.as_ref().is_some_and(is_accepted_submit)
        {
            status_structured_output
        } else {
            result_report.or(status_structured_output)
        };
        let has_submitted_reply = report.as_ref().is_some_and(is_accepted_submit);
        // A failed status read must not discard an answer already in run.result.
        if !has_submitted_reply && status_error.as_ref().is_some_and(&handle_runner_outage) {
            return Handled;
        }
        if waiting_for_continuation {
            let _ = ports.store().refresh_llm_attempt(
                &attempt.attempt_id,
                now.saturating_add(1_000),
                now,
            );
            return Handled;
        }
        let record_run_end = |outcome| {
            if own_run_id.is_empty() {
                return Ok(());
            }
            prefrontal_base::routing_report::record_attempt_end(
                ports.store(),
                attempt,
                &own_run_id,
                outcome,
                now,
            )
        };
        let record_interrupted_end = || {
            if let Err(error) = record_run_end(RouteOutcome::Interrupted) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist interrupted consult run end: {error}");
            }
        };
        use prefrontal_base::llm_runner_consumer::spend_limit::SpendLimitEvidence;
        if !has_submitted_reply
            && attempt.state == LlmAttemptState::Sent
            && run_state.is_some_and(|state| {
                match SpendLimitEvidence::from_run_end(state, provider_error.as_ref()) {
                    SpendLimitEvidence::Declined { .. } => true,
                    SpendLimitEvidence::MaySwitch(_) | SpendLimitEvidence::CannotSwitch(_) => {
                        crate::consult::runtime::spend_recovery::opted_in(ports.as_ref(), attempt)
                    }
                    SpendLimitEvidence::NoLimit => false,
                }
            })
        {
            if let Some(error) = crate::consult::runtime::spend_recovery::spend_error(
                provider_error
                    .as_ref()
                    .and_then(|error| error.get("detail")),
                !status_without_step,
            ) {
                record_interrupted_end();
                let result = ports.store().reject_llm_attempt_reply(
                    &attempt.attempt_id,
                    &error.to_string(),
                    None,
                    now,
                );
                if attempt_write_applied(
                    &attempt.attempt_id,
                    "record spending limit at run end",
                    result,
                ) {
                    self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                }
                return Handled;
            }
        }
        // A send that carried a reply contract is answered by the value Broca validated
        // (`structured_output.value`, the input of the run's submit_result call in a seat's
        // tool loop) when it reports one; otherwise the run's final text is decoded.
        // The same phase decoder reads either source, so a run without a validated value
        // still gets its text judged. A submit_result input Broca reports as failing
        // validation normally re-asks with Broca's errors. A complete best-effort spec
        // aggregate may instead pass the typed compatibility check; its phase still
        // enforces emission, ruling, provenance and convergence guards below.
        let mut invalid_submission = None;
        let mut missing_submission = false;
        if let Some(contract) = contract {
            let report_run_id = own_run_id.clone();
            let reply = prefrontal_base::structured_output::ContractReply::from_report(
                report.as_ref(),
                contract.mode(),
            );
            missing_submission = matches!(
                reply,
                prefrontal_base::structured_output::ContractReply::Absent
            );
            let compatible = report.as_ref().and_then(|report| {
                crate::consult::reply_contracts::best_effort_decoded_reply(&contract, report)
            });
            let harvested_from = if let Some(compatible) = compatible {
                text = Some(compatible);
                reply_is_reasoning = false;
                "best_effort_decoded"
            } else {
                match reply {
                    prefrontal_base::structured_output::ContractReply::Submitted(submitted) => {
                        text = Some(submitted);
                        reply_is_reasoning = false;
                        "structured_output"
                    }
                    prefrontal_base::structured_output::ContractReply::Invalid(invalid) => {
                        // Kept as the rejected reply, so the record shows what the model
                        // submitted; no decoder reads it.
                        if let Some(value_text) = invalid.value_text.clone() {
                            text = Some(value_text);
                            reply_is_reasoning = false;
                        }
                        invalid_submission = Some(invalid);
                        "structured_output_invalid"
                    }
                    prefrontal_base::structured_output::ContractReply::Text => "final_text",
                    prefrontal_base::structured_output::ContractReply::Absent => {
                        if attempt_reply_repair_marker(attempt).is_some() {
                            "final_text"
                        } else {
                            "submission_absent"
                        }
                    }
                }
            };
            Self::record_consult_contract_run(
                ports.store(),
                attempt,
                root,
                &report_run_id,
                &contract,
                report.as_ref(),
                text.as_deref().filter(|_| {
                    !reply_is_reasoning
                        && invalid_submission.is_none()
                        && (!missing_submission || attempt_reply_repair_marker(attempt).is_some())
                }),
                harvested_from,
                now,
            );
        }
        let consult = ports
            .store()
            .get_consult(&attempt.consult_id)
            .ok()
            .flatten();
        let resume_refusal = provider_error
            .as_ref()
            .filter(|error| is_runner_resume_refusal(error));
        let recorded_provider_error = provider_error
            .as_ref()
            .filter(|error| !error.is_null() && resume_refusal.is_none());
        use prefrontal_base::llm_runner_consumer::refusal_rule::{
            spending_placement_run_error, SPENDING_PLACEMENT_CHANGED,
        };
        use prefrontal_base::llm_runner_consumer::SpendingWait;
        let spending_changed = recorded_provider_error.is_some_and(spending_placement_run_error);
        // An accepted submit is complete even if the closing step failed. Keep
        // recording the provider outcome, but recover only runs without a submit.
        let run_errored = run_state == Some(LlmRunnerLineageRunState::Error);
        let spending_wait = recorded_provider_error
            .and_then(SpendingWait::from_run_error)
            .filter(|_| run_errored);
        if let Some(wait) =
            spending_wait.filter(|_| !has_submitted_reply && attempt.state == LlmAttemptState::Sent)
        {
            record_interrupted_end();
            self.settle_consult_spending_wait(ports.as_ref(), attempt, wait, now);
            return Handled;
        }
        // A withdrawn model catalog says nothing about the account or the model.
        let catalog_withdrawn = self.observes_catalog_code(
            provider_error
                .as_ref()
                .and_then(|error| error["provider_code"].as_str()),
        );
        if let Some(consumer) = consumer.filter(|_| {
            catalog_withdrawn
                && run_errored
                && !has_submitted_reply
                && attempt.state == LlmAttemptState::Sent
        }) {
            match self
                .hold_stopped_seat_turn(
                    ports.as_ref(),
                    root,
                    consumer,
                    attempt,
                    &own_run_id,
                    usage.as_ref(),
                    now,
                )
                .await
            {
                catalog_hold::CatalogStop::Held => {
                    record_interrupted_end();
                    return Handled;
                }
                catalog_hold::CatalogStop::Waits => return Handled,
                catalog_hold::CatalogStop::Other => {}
            }
        }
        let cooldown_signal = if catalog_withdrawn || spending_changed || spending_wait.is_some() {
            None
        } else {
            self.capture_consult_cooldown_sources(
                ports.as_ref(),
                attempt,
                recorded_provider_error,
                now,
            )
            .await
        };
        let cooldown_classified = cooldown_signal.is_some();
        let run_interrupted = run_state == Some(LlmRunnerLineageRunState::Interrupted);
        if run_interrupted && resume_refusal.is_none() && !has_submitted_reply && !spending_changed
        {
            match self
                .continue_interrupted_consult_attempt(
                    ports.as_ref(),
                    attempt,
                    root,
                    consumer,
                    &own_run_id,
                    usage.as_ref(),
                    snapshot.as_ref(),
                    now,
                )
                .await
            {
                Ok(true) => {
                    record_interrupted_end();
                    return Handled;
                }
                Ok(false) => {}
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: interrupted consult {} waiting for session history: {error}", attempt.attempt_id);
                    let _ = ports.store().reschedule_llm_attempt(
                        &attempt.attempt_id,
                        now.saturating_add(1_000),
                        now,
                    );
                    return Handled;
                }
            }
        }
        let reply_missing =
            reply_is_reasoning || text.as_deref().is_none_or(|reply| reply.trim().is_empty());
        let provider_failed = !has_submitted_reply
            && (run_errored
                || run_interrupted
                || resume_refusal.is_some()
                || (reply_missing && recorded_provider_error.is_some()));
        let cut_at_output_limit = final_step_finish_reason.as_deref().is_some_and(|finish| {
            finish
                .trim()
                .eq_ignore_ascii_case(prefrontal_base::llm_runner_consumer::LENGTH_FINISH)
        }) || seat_result.as_ref().and_then(Option::as_ref).is_some_and(
            |result| {
                prefrontal_base::llm_runner_consumer::run_cut_at_output_limit(
                    None,
                    result.finish_member.as_ref(),
                )
            },
        );
        let output_cut_off = final_step_finish_reason.as_deref() == Some("length")
            && (reply_missing
                || text
                    .as_deref()
                    .is_some_and(|text| crate::consult::harvest::reply_text_is_cut_off(text)));
        let seat_output_exhausted = !has_submitted_reply
            && matches!(attempt.phase, ConsultPhase::Fanout | ConsultPhase::Merge)
            && seat_result.as_ref().is_some_and(|result| {
                result.as_ref().is_some_and(|result| {
                    result.state == LlmRunnerLineageRunState::Completed
                        && Some(result.run_id.as_str()) == seat_run_id.as_deref()
                })
            })
            && run_state == Some(LlmRunnerLineageRunState::Completed)
            && output_cut_off;
        // A merge with recorded sections keeps its existing continuation. Claim it
        // before the general repair turn so the two recoveries cannot both send.
        // Output exhaustion still settles below without asking for a content rewrite.
        if !provider_failed
            && !seat_output_exhausted
            && !(reply_missing && cut_at_output_limit)
            && cooldown_signal.is_none()
            && provider_error.as_ref().is_none_or(Value::is_null)
            && !final_step_finish_reason
                .as_deref()
                .is_some_and(prefrontal_base::llm_runner_consumer::is_provider_refusal_finish)
            && attempt_reply_repair_marker(attempt).is_none()
            && consult
                .as_ref()
                .is_some_and(|consult| consult.kind == ConsultKind::Spec)
            && self
                .continue_malformed_spec_merge_reply(
                    ports.as_ref(),
                    attempt,
                    root,
                    consumer,
                    snapshot
                        .as_ref()
                        .map(|snapshot| snapshot.messages.as_slice()),
                    text.as_deref(),
                    invalid_submission
                        .as_ref()
                        .map(|invalid| invalid.detail.as_str()),
                    run_state,
                    script.is_some(),
                    now,
                )
                .await
        {
            // The original run has ended even while its reply continuation is
            // pending. Preserve its usage before returning to the probe loop.
            if let Err(error) = record_run_end(RouteOutcome::ContractError) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist reply-continuation route.report: {error}");
            }
            if let Some(usage) = usage.as_ref() {
                let usage_json = crate::spec::spend::priced_attempt_usage(
                    self.ctx.route_cooldown_recorder.as_ref(),
                    attempt,
                    usage,
                )
                .await
                .to_string();
                if let Err(error) =
                    ports
                        .store()
                        .record_attempt_usage(&attempt.attempt_id, Some(&usage_json), now)
                {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not record terminal Broca usage for consult attempt {}: {error}", attempt.attempt_id);
                }
            }
            return Handled;
        }
        let may_repair = run_state == Some(LlmRunnerLineageRunState::Completed)
            && consult
                .as_ref()
                .is_some_and(|consult| !consult.phase.is_terminal())
            && provider_error.as_ref().is_none_or(Value::is_null)
            && !final_step_finish_reason.as_deref().is_some_and(|reason| {
                prefrontal_base::llm_runner_consumer::is_provider_refusal_finish(reason)
                    || reason.eq_ignore_ascii_case("length")
            })
            && !seat_result
                .as_ref()
                .and_then(Option::as_ref)
                .is_some_and(|result| {
                    prefrontal_base::llm_runner_consumer::run_cut_at_output_limit(
                        None,
                        result.finish_member.as_ref(),
                    )
                });
        let mut exhausted_reply_repair = false;
        if may_repair {
            let refusal = if missing_submission {
                Some(ReplyRepairRefusal {
                    kind: ReplyRepairKind::MissingSubmit,
                    code: "submit_tool_absent",
                    detail: "turn ended without calling submit_result".into(),
                })
            } else if let Some(invalid) = invalid_submission.as_ref() {
                // Use the same decision as harvest below, after the typed decoder's
                // best-effort compatibility check has accepted or refused the value.
                Some(ReplyRepairRefusal {
                    kind: ReplyRepairKind::InvalidSubmission,
                    code: "structured_output_invalid",
                    detail: invalid.detail.clone(),
                })
            } else {
                text.as_deref().and_then(|text| {
                    consult.as_ref().and_then(|consult| {
                        self.consult_reply_content_refusal(
                            ports.as_ref(),
                            attempt,
                            consult.kind,
                            text,
                            reply_is_reasoning,
                        )
                    })
                })
            };
            if let Some(refusal) = refusal {
                if attempt_reply_repair_marker(attempt).is_some()
                    || spec_merge_reply_continuation_claimed(attempt)
                {
                    exhausted_reply_repair = true;
                    let _ = ports.store().record_llm_attempt_reply_repair_refusal(
                        &attempt.attempt_id,
                        &refusal.record().to_string(),
                    );
                } else {
                    match self
                        .repair_consult_reply(
                            ports.as_ref(),
                            attempt,
                            root,
                            consumer,
                            &own_run_id,
                            usage.as_ref(),
                            &refusal,
                            now,
                        )
                        .await
                    {
                        Ok(true) => {
                            if let Err(error) = record_run_end(RouteOutcome::ContractError) {
                                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist repaired-run route.report: {error}");
                            }
                            return Handled;
                        }
                        Ok(false) => {}
                        Err(error) => {
                            final_result_for_stopped_send = false;
                            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not prepare reply repair {}: {error}", attempt.attempt_id);
                        }
                    }
                }
            }
        }
        for original in [
            attempt_reply_repair_marker(attempt),
            attempt_runner_continuation_marker(attempt),
        ]
        .into_iter()
        .flatten()
        .filter_map(|marker| {
            serde_json::from_value::<prefrontal_base::llm_runner_consumer::BrocaUsage>(
                marker["originalUsage"].clone(),
            )
            .ok()
        })
        .chain(catalog_hold::stopped_turn_usage(attempt))
        {
            // Attempt usage is write-once. Bank every run together only after the
            // recovery ends, rather than losing the cost of either model call.
            let total =
                usage.get_or_insert_with(prefrontal_base::llm_runner_consumer::BrocaUsage::default);
            total.input_tokens = total.input_tokens.saturating_add(original.input_tokens);
            total.cached_input_tokens = total
                .cached_input_tokens
                .saturating_add(original.cached_input_tokens);
            total.cache_write_tokens = total
                .cache_write_tokens
                .saturating_add(original.cache_write_tokens);
            total.output_tokens = total.output_tokens.saturating_add(original.output_tokens);
            total.retries_used = total.retries_used.saturating_add(original.retries_used);
            total.reasoning_tokens = total
                .reasoning_tokens
                .zip(original.reasoning_tokens)
                .map(|(a, b)| a.saturating_add(b));
        }
        let run_never_started = run_errored
            && status_without_step
            && text.as_deref().is_none_or(|reply| reply.trim().is_empty())
            && invalid_submission.is_none()
            && attempt_reply_repair_marker(attempt).is_none()
            && attempt_runner_continuation_marker(attempt).is_none()
            && !catalog_hold::continues_stopped_turn(attempt)
            && usage.as_ref().is_none_or(|usage| {
                usage.output_tokens == 0 && usage.reasoning_tokens.unwrap_or(0) == 0
            })
            && (snapshot.is_some()
                || seat_result.as_ref().is_some_and(|result| {
                    result
                        .as_ref()
                        .is_some_and(|result| result.finish_member.is_none())
                }));
        let pre_start_refusal = run_never_started
            .then(|| {
                let repeatable =
                    !cooldown_classified && consult_active_turn_marker(attempt).is_none();
                if review_reseat::review_seat(attempt) {
                    review_reseat::run_refusal(recorded_provider_error, repeatable)
                } else {
                    consult
                        .as_ref()
                        .filter(|consult| consult.kind == ConsultKind::Spec)
                        .and_then(|_| {
                            review_reseat::spec_leg_refusal(
                                attempt,
                                recorded_provider_error,
                                repeatable,
                            )
                        })
                }
            })
            .flatten();
        if let Some(error) = provider_error.as_ref().filter(|error| {
            !has_submitted_reply
                && pre_start_refusal.is_none()
                && (prefrontal_base::routing_wait::terminal_concurrency_full_reset(error).is_some()
                    || ["provider_code", "class", "code"]
                        .iter()
                        .any(|key| error[*key] == "account_limit_exhausted"))
        }) {
            if let Some(usage) = usage.as_ref() {
                let _ = ports.store().record_attempt_usage(
                    &attempt.attempt_id,
                    Some(&usage.as_json_value().to_string()),
                    now,
                );
            }
            if self
                .schedule_account_limited_consult_episode(ports.clone(), attempt, error, now)
                .await
            {
                return Handled;
            }
        }
        let is_spec_merge = attempt.phase == ConsultPhase::Merge
            && consult
                .as_ref()
                .is_some_and(|consult| consult.kind == ConsultKind::Spec);
        let is_spec_gather = attempt.phase == ConsultPhase::Gather
            && consult
                .as_ref()
                .is_some_and(|consult| consult.kind == ConsultKind::Spec);
        let mut refusal_evidence = None;
        if let Some(provider_error) = recorded_provider_error {
            let mut error_value = json!({
                "code": if spending_changed {
                    SPENDING_PLACEMENT_CHANGED
                } else if is_spec_merge {
                    provider_error.get("code").and_then(Value::as_str)
                        .or_else(|| provider_error.get("provider_code").and_then(Value::as_str))
                        .unwrap_or_else(|| terminal_provider_error_code(text.as_deref()))
                } else {
                    terminal_provider_error_code(text.as_deref())
                },
            });
            if !spending_changed {
                error_value["provider"] = provider_error.clone();
            }
            // A failed run still spent tokens; the row says how many beside the cause.
            if let Some(usage) = usage.as_ref() {
                error_value["input_tokens"] = json!(usage.input_tokens);
                error_value["output_tokens"] = json!(usage.output_tokens);
                error_value["reasoning_tokens"] = json!(usage.reasoning_tokens);
            }
            if pre_start_refusal.is_some() {
                refusal_evidence = Some(error_value);
            } else if let Err(error) = ports.store().record_attempt_error(
                &attempt.attempt_id,
                &error_value.to_string(),
                now,
            ) {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: could not record terminal provider error for consult attempt {}: {error}",
                    attempt.attempt_id
                );
            }
        }
        if let Some(usage) = usage.as_ref() {
            let usage_json = if ports
                .store()
                .get_consult(&attempt.consult_id)
                .ok()
                .flatten()
                .is_some_and(|c| c.kind == ConsultKind::Spec)
            {
                crate::spec::spend::priced_attempt_usage(
                    self.ctx.route_cooldown_recorder.as_ref(),
                    attempt,
                    usage,
                )
                .await
                .to_string()
            } else {
                usage.as_json_value().to_string()
            };
            if let Err(error) =
                ports
                    .store()
                    .record_attempt_usage(&attempt.attempt_id, Some(&usage_json), now)
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: could not record terminal Broca usage for consult attempt {}: {error}",
                    attempt.attempt_id
                );
            }
        }
        if let (Some(error), Some(consult)) = (
            resume_refusal.filter(|_| !has_submitted_reply),
            consult.as_ref(),
        ) {
            // The old run is already terminal. Do not send it another continuation:
            // start with the frozen request on a new session without counting
            // the interrupted run against this seat's retry limit.
            if attempt.state != LlmAttemptState::Canceling
                && !attempt_write_applied(
                    &attempt.attempt_id,
                    "begin_canceling",
                    ports.store().begin_canceling(attempt, now),
                )
            {
                return Inconclusive;
            }
            let evidence = json!({
                "code": FROZEN_RENDER_CONFIG_DRIFT,
                "runner": error,
            });
            let replaced = self.create_canceling_grace_replacement(
                ports.as_ref(),
                consult,
                attempt,
                &evidence.to_string(),
                now,
            );
            if replaced.is_ok_and(|replacement| replacement.is_some()) {
                record_interrupted_end();
                ports.rearm_recovery(consult_attempt_reply_rearm_site(consult.kind));
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                return Handled;
            }
            return Inconclusive;
        }
        if let Some(refusal) = pre_start_refusal {
            let mut evidence =
                refusal_evidence.unwrap_or_else(|| json!({"code": RUN_ENDED_IN_ERROR}));
            refusal.record(&mut evidence);
            let settled = attempt_write_applied(
                &attempt.attempt_id,
                "settle refused run",
                ports.store().reject_llm_attempt_reply(
                    &attempt.attempt_id,
                    &evidence.to_string(),
                    None,
                    now,
                ),
            );
            if settled {
                if let Some(consult) = consult.as_ref() {
                    ports.rearm_recovery(consult_attempt_reply_rearm_site(consult.kind));
                }
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            }
            return settled.into();
        }
        // A length finish means the model hit its output ceiling. An empty or
        // reasoning-only result is one shape of that; a cut-off answer is the other.
        // The cut-off text is not a reply: reading it as one records a budget miss as
        // an unparseable answer and retries the same ceiling. Either shape takes the
        // exhaustion path, which steps the effort down or re-seats the slot.
        if seat_output_exhausted {
            let recovery = self
                .output_exhaustion_recovery(ports.as_ref(), attempt)
                .await;
            let error = json!({
                "code": "output_exhausted_without_answer",
                "attempt_id": attempt.attempt_id,
                "run_id": seat_run_id,
                "final_step_finish_reason": "length",
                "input_tokens": usage.as_ref().map(|usage| usage.input_tokens),
                "output_tokens": usage.as_ref().map(|usage| usage.output_tokens),
                "reasoning_tokens": usage.as_ref().map(|usage| usage.reasoning_tokens),
                "answer_missing": reply_missing,
                "reply_cut_off": !reply_missing,
                "reasoning_only": usage.as_ref().and_then(|usage| usage.reasoning_tokens.map(|reasoning| usage.output_tokens > 0 && usage.output_tokens == reasoning)),
                "recovery": recovery,
                "prior_error": attempt.error_json.as_deref().and_then(|raw| serde_json::from_str::<Value>(raw).ok()),
            });
            let settled = ports
                .store()
                .reject_llm_attempt_reply(
                    &attempt.attempt_id,
                    &error.to_string(),
                    text.as_deref().filter(|_| !reply_missing),
                    now,
                )
                .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(_)));
            if settled {
                if let Some(consult) = consult.as_ref() {
                    ports.rearm_recovery(
                        crate::consult::harvest::consult_attempt_reply_rearm_site(consult.kind),
                    );
                }
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            }
            return settled.into();
        }
        // A run cut at the output limit is not only a fanout seat's problem. A
        // merge or any other reply judged below (a campaign proposal, a discuss
        // answer) can be cut the same way, and its missing text must not be read
        // as the model's malformed answer. The code names the cut so the phase's
        // driver moves the work to another model instead of re-asking this one.
        if !provider_failed && reply_missing && cut_at_output_limit {
            let error = json!({
                "code": crate::consult::harvest::OUTPUT_TRUNCATED,
                "message": "the run reached the model's output limit before it wrote a reply, most likely by spending the limit on reasoning",
                "attempt_id": attempt.attempt_id,
                "run_id": seat_run_id,
                "final_step_finish_reason": "length",
                "input_tokens": usage.as_ref().map(|usage| usage.input_tokens),
                "output_tokens": usage.as_ref().map(|usage| usage.output_tokens),
                "reasoning_tokens": usage.as_ref().map(|usage| usage.reasoning_tokens),
            });
            let settled = ports
                .store()
                .reject_llm_attempt_reply(&attempt.attempt_id, &error.to_string(), None, now)
                .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(_)));
            if settled {
                if let Some(consult) = consult.as_ref() {
                    ports.rearm_recovery(
                        crate::consult::harvest::consult_attempt_reply_rearm_site(consult.kind),
                    );
                }
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            }
            return settled.into();
        }
        if run_errored && recorded_provider_error.is_none() {
            // Broca's status can report Error without the provider's text. Say so on
            // the row, so the terminal record names a provider failure rather than
            // falling back to a generic no-result label.
            let detail = if reply_missing {
                "the run ended in error at Broca with no reply"
            } else {
                "the run ended in error at Broca; no provider error was recorded"
            };
            let _ = ports.store().record_attempt_error(
                &attempt.attempt_id,
                &json!({ "code": crate::consult::harvest::RUN_ENDED_IN_ERROR, "detail": detail })
                    .to_string(),
                now,
            );
        }
        if run_errored && is_spec_gather && !has_submitted_reply && !spending_changed {
            // A terminal Broca run cannot answer on this send id. The gather driver
            // reads the stored cause and decides whether it can start a fresh run.
            let settled = attempt_write_applied(
                &attempt.attempt_id,
                "begin_canceling",
                ports.store().begin_canceling(attempt, now),
            ) && ports
                .store()
                .fail_canceling_after_grace(
                    &attempt.attempt_id,
                    &json!({"code":crate::consult::harvest::RUN_ENDED_IN_ERROR}).to_string(),
                    now,
                )
                .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(_)));
            if settled {
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            }
            return settled.into();
        }
        let billing_exhausted_at_synthesis = attempt.phase == ConsultPhase::Synthesize
            && recorded_provider_error
                .is_some_and(crate::consult::runtime::billing_exhausted_error);
        // A failed chair run must settle before scheduling a retry:
        // a provider's retry-after date delays the next request, not this failure.
        // Other phases keep their own missing-reply recovery, including Classify's
        // conservative default.
        if run_errored
            && (is_spec_merge || billing_exhausted_at_synthesis || spending_changed)
            && !has_submitted_reply
        {
            if !attempt_write_applied(
                &attempt.attempt_id,
                "begin_canceling",
                ports.store().begin_canceling(attempt, now),
            ) || ports
                .store()
                .settle_canceling(
                    &attempt.attempt_id,
                    prefrontal_core::consult::ProbeDisposition::ConfirmedTerminal,
                    now,
                )
                .is_err()
            {
                return Inconclusive;
            }
            let mut failed = attempt.clone();
            failed.state = LlmAttemptState::Failed;
            if is_spec_merge && cooldown_classified {
                self.park_spec_provider_retry_after(
                    ports.clone(),
                    &failed,
                    recorded_provider_error,
                    now,
                )
                .await;
            }
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] terminal consult error settled attempt_id={} settled_at={} provider_error={}",
                attempt.attempt_id, now,
                recorded_provider_error.map_or_else(|| "unavailable".to_string(), Value::to_string),
            );
            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            return Handled;
        }
        if run_interrupted {
            // Mark the row so the cancel-grace resolution can tell Broca's interruption
            // (resend the prompt) from a run that finished with nothing (the model's
            // failure). Any provider error stays nested, where the rate-limit reader
            // and the permanent-refusal check look for it.
            let mut error = json!({
                "code": prefrontal_base::worker_liveness::RUN_INTERRUPTED,
                "detail": "Broca interrupted the run before it finished (a Broca restart ends in-flight runs this way)",
            });
            if let Some(provider_error) = recorded_provider_error {
                error["provider"] = provider_error.clone();
            }
            let _ =
                ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &error.to_string(), now);
        }
        // The provider refused the input on safety grounds: the run finished cleanly at
        // Broca with no answer, often with the model's reasoning. That is not a malformed
        // reply, and neither a same-model retry nor an in-session re-ask can help: the model
        // refuses the same input again. The attempt fails as `provider_refused` before any
        // phase reads the text, and each phase's driver moves the work to another model or
        // fails it by name.
        if !provider_failed
            && !has_submitted_reply
            && final_step_finish_reason
                .as_deref()
                .is_some_and(prefrontal_base::llm_runner_consumer::is_provider_refusal_finish)
        {
            return self
                .settle_provider_refused_consult_attempt(
                    ports.clone(),
                    attempt,
                    text.as_deref(),
                    reply_is_reasoning,
                    final_step_finish_reason.as_deref().unwrap_or_default(),
                    now,
                )
                .into();
        }
        if let Some(consult) = consult.as_ref() {
            ports.rearm_recovery(crate::consult::harvest::consult_attempt_reply_rearm_site(
                consult.kind,
            ));
        }
        let accepts_omitted_panel_size = consult
            .as_ref()
            .is_some_and(|consult| consult.effective_config_json.is_some());
        // Classify keeps its own no-output handling (it banks the conservative
        // default on its final strike), so a provider failure reaches it as a run
        // with no reply. Every other arm settles nothing and lets the ladder act.
        let classify_text = text.as_deref().filter(|_| !provider_failed);
        let accepted = if provider_failed && attempt.phase != ConsultPhase::Classify {
            false
        } else if let Some(invalid) = invalid_submission.as_ref() {
            self.reject_invalid_structured_submission(
                ports.as_ref(),
                attempt,
                consult.as_ref().map(|consult| consult.kind),
                invalid,
                now,
            )
        } else if let Some(consult) = consult.as_ref().filter(|consult| {
            // Fanout before a refire's first panel; merge before a mint-only
            // refire's generation leg.
            consult.kind == ConsultKind::Spec
                && matches!(attempt.phase, ConsultPhase::Fanout | ConsultPhase::Merge)
                && attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT
        }) {
            let folder = self.report_folder(ports.as_ref(), consult).await;
            self.harvest_spec_ruling_application(
                ports.as_ref(),
                attempt,
                &folder.path,
                text.as_deref(),
                now,
            )
        } else if consult.as_ref().is_some_and(|consult| {
            crate::spec::is_spec_evidence_regather(
                consult.kind,
                attempt.phase,
                &attempt.subject_key,
            )
        }) {
            text.as_deref().is_some_and(|text| {
                self.harvest_spec_evidence_regather(ports.as_ref(), attempt, text, now)
            })
        } else if consult.as_ref().is_some_and(|consult| {
            consult.kind == ConsultKind::Spec && attempt.phase == ConsultPhase::Fanout
        }) {
            self.harvest_spec_member(
                ports.as_ref(),
                attempt,
                text.as_deref(),
                reply_is_reasoning,
                now,
            )
        } else {
            match attempt.phase {
                ConsultPhase::Gather => text.as_deref().is_some_and(|text| {
                    self.harvest_consult_gather_final_json(ports.as_ref(), attempt, text, now)
                }),
                ConsultPhase::Classify => {
                    match self
                        .harvest_classify_reply(
                            ports.as_ref(),
                            attempt,
                            classify_text,
                            accepts_omitted_panel_size,
                            now,
                        )
                        .await
                    {
                        ClassifyHarvest::Settled(accepted) => accepted,
                    }
                }
                ConsultPhase::Fanout => self.harvest_verdict_member(
                    ports.as_ref(),
                    attempt,
                    text.as_deref(),
                    reply_is_reasoning,
                    now,
                ),
                ConsultPhase::Merge => {
                    if consult.as_ref().is_some_and(|consult| {
                        consult.kind == ConsultKind::Spec
                            && attempt.subject_key == SPEC_MINT_ONLY_AGGREGATOR_SUBJECT
                    }) {
                        self.harvest_spec_mint_only_aggregator(
                            ports.as_ref(),
                            attempt,
                            text.as_deref(),
                            now,
                        )
                    } else if consult
                        .as_ref()
                        .is_some_and(|consult| consult.kind == ConsultKind::Spec)
                    {
                        self.harvest_spec_aggregator_with_state(
                            ports.as_ref(),
                            attempt,
                            text.as_deref(),
                            usage.as_ref().map(|usage| usage.output_tokens as i64),
                            run_state,
                            now,
                        )
                        .await
                    } else {
                        text.as_deref().is_some_and(|text| {
                            self.harvest_consult_merge_output(ports.as_ref(), attempt, text, now)
                        })
                    }
                }
                ConsultPhase::Synthesize => {
                    if let Some(consult) = consult.as_ref().filter(|consult| {
                        consult.kind == ConsultKind::Spec
                            && attempt.subject_key == SPEC_SLICE_PLAN_REASK_SUBJECT
                    }) {
                        let folder = self.report_folder(ports.as_ref(), consult).await;
                        self.harvest_spec_slice_plan_reask(
                            ports.as_ref(),
                            attempt,
                            &folder.path,
                            text.as_deref(),
                            now,
                        )
                    } else {
                        text.as_deref().is_some_and(|text| {
                            self.harvest_consult_synthesis(ports.as_ref(), attempt, text, now)
                        })
                    }
                }
                _ => false,
            }
        };
        if cooldown_signal.is_some() && !has_submitted_reply {
            if self
                .park_spec_provider_retry_after(
                    ports.clone(),
                    attempt,
                    provider_error.as_ref().filter(|error| !error.is_null()),
                    now,
                )
                .await
            {
                return Handled;
            }
            return self
                .settle_rate_limited_consult_attempt(ports.clone(), attempt, now)
                .into();
        }
        if accepted {
            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
        }
        // A final reply tied to this completed run cannot improve on another
        // read. Do not mark missing results, transient harvest failures or a
        // different turn's reply as final.
        if !accepted
            && exhausted_reply_repair
            && !provider_failed
            && !reply_missing
            && !own_run_id.is_empty()
            && (has_submitted_reply
                || seat_result
                    .as_ref()
                    .and_then(Option::as_ref)
                    .is_some_and(|result| {
                        result.state == LlmRunnerLineageRunState::Completed
                            && result.final_message.is_some()
                    })
                || own_lineage.is_some_and(|snapshot| {
                    snapshot.lineage_state.state == Some(LlmRunnerLineageRunState::Completed)
                }))
            && ports
                .store()
                .get_llm_attempt(&attempt.attempt_id)
                .is_ok_and(|current| {
                    current.is_some_and(|current| {
                        current.state == attempt.state
                            && current.session_id == attempt.session_id
                            && turn_identity(&current) == turn
                            && ports
                                .store()
                                .record_consult_terminal_reply_refusal(
                                    &current,
                                    &turn.1,
                                    &own_run_id,
                                )
                                .is_ok_and(|recorded| recorded)
                    })
                })
        {
            return RefusedFinal;
        }
        if !accepted
            && reply_missing
            && invalid_submission.is_none()
            && final_result_for_stopped_send
        {
            FinalWithoutReply
        } else {
            accepted.into()
        }
    }

    /// Harvest a verdict-consult panel member's reply. Every refusal RECORDS why
    /// (an error code plus the rejected bytes on the attempt row) and fails the
    /// attempt, so the member is replaced and the terminal report can name the
    /// cause. A bare `false` here would end the consult as `panel_exhausted` with
    /// an empty verdict, although the runner holds complete replies.
    pub fn harvest_verdict_member(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: Option<&str>,
        text_is_reasoning: bool,
        now: i64,
    ) -> bool {
        Self::harvest_verdict_member_from_store(
            ports.store(),
            attempt,
            text,
            text_is_reasoning,
            now,
        )
    }

    pub(crate) fn harvest_verdict_member_from_store(
        store: &AlfonsoCoreStore,
        attempt: &LlmAttemptRecord,
        text: Option<&str>,
        text_is_reasoning: bool,
        now: i64,
    ) -> bool {
        let reject = |code: &str, detail: String, rejected_text: Option<&str>| {
            let mut error = json!({"code": code, "detail": detail});
            if text_is_reasoning {
                error[crate::consult::harvest::REJECTED_TEXT_KIND_KEY] = json!("reasoning");
            }
            let error = error.to_string();
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] verdict member reply refused attempt_id={} code={code} detail_bytes={}",
                attempt.attempt_id, detail.len()
            );
            let _ = store.reject_llm_attempt_reply(&attempt.attempt_id, &error, rejected_text, now);
            false
        };
        let Some(text) = text else {
            return false;
        };
        let Some(rows) = merge::closed_items(store, attempt, SeatRecordTool::Claim, now) else {
            return false;
        };
        if text_is_reasoning {
            return reject(
                "member_reply_unparseable",
                "the run produced reasoning, not an answer".to_string(),
                Some(text),
            );
        }
        let Some(mut verdict) = parse_consult_json(text) else {
            return reject(
                "member_reply_unparseable",
                "verdict member reply contains no JSON object".to_string(),
                Some(text),
            );
        };
        if let Some(claims) = verdict.get_mut("claims").and_then(Value::as_array_mut) {
            let Some(merged) =
                merge::merge_for_reply(attempt, &rows, std::mem::take(claims), |item| {
                    item["id"].as_str()
                })
            else {
                return false;
            };
            *claims = merged;
        }
        if !validate_member_verdict(&verdict) {
            return reject(
                "member_verdict_invalid_shape",
                "verdict member reply is not a member verdict (status, claims, requests)"
                    .to_string(),
                Some(text),
            );
        }
        let basis = match store.panel_round_evidence_watermark(&attempt.consult_id, attempt.round) {
            Ok(basis) => basis,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: verdict member harvest could not read panel rounds for {}: {error}",
                    attempt.attempt_id
                );
                return false;
            }
        };
        let Some(basis) = basis else {
            // A module-side gap, not the model's: the round the attempt names has
            // no ledger row. Recorded as an attempt error so it is visible, kept
            // retryable because the row may land on the next pass.
            let _ = store.record_attempt_error(
                &attempt.attempt_id,
                &json!({"code": "panel_round_missing", "detail": format!("no panel round {} for this consult", attempt.round)}).to_string(),
                now,
            );
            return false;
        };
        let evidence = match store.list_consult_evidence_statuses(&attempt.consult_id, basis) {
            Ok(evidence) => evidence,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: verdict member harvest could not read evidence for {}: {error}",
                    attempt.attempt_id
                );
                return false;
            }
        };
        let (verdict, flags) = match normalize_member_verdict(
            verdict,
            attempt,
            basis,
            &evidence,
            attempt_flag(attempt, "forced_final"),
        ) {
            Ok(normalized) => normalized,
            Err(reason) => return reject("member_verdict_not_normalizable", reason, Some(text)),
        };
        match store.record_member_verdict(
            &attempt.attempt_id,
            &attempt.subject_key,
            &verdict.to_string(),
            &flags,
            now,
        ) {
            Ok(FenceOutcome::Applied(())) => true,
            Ok(FenceOutcome::Lost) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] verdict member record lost the fence attempt_id={} (another writer settled it)",
                    attempt.attempt_id
                );
                false
            }
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: verdict member record failed for {}: {error}",
                    attempt.attempt_id
                );
                false
            }
        }
    }

    pub fn harvest_consult_merge_output(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: &str,
        now: i64,
    ) -> bool {
        // A bare `false` from this arm sends the attempt into cancel-grace with
        // nothing on its row, and the resolver then mints a same-strike
        // replacement of the identical payload (the same shape as the
        // Synthesize arm). Every exit records why: the model's malformed output
        // as a permanent class, the two internal-state exits as their own codes.
        let record_refusal = |code: &str, class: &str, message: String| {
            // The message of an unparseable reply quotes the reply; it is on the attempt's row.
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] merge attempt {} refused: {code} reply_bytes={}",
                attempt.attempt_id,
                text.len()
            );
            let error_json =
                json!({ "code": code, "class": class, "message": message }).to_string();
            if let Err(error) =
                ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &error_json, now)
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: could not record merge refusal {code} for {}: {error}",
                    attempt.attempt_id
                );
            }
            false
        };
        let (output, dropped) = match parse_gather_final_output_with_repairs(text) {
            Ok(decoded) => decoded,
            Err(error) => {
                let head: String = text.chars().take(400).collect();
                return record_refusal(
                    "merge_output_unparseable",
                    "permanent",
                    format!("merge reply was not the final-output shape ({} bytes): {error}; head: {head}", text.len()),
                );
            }
        };
        let context = match consult_gather_registry_context(attempt) {
            Ok(context) => context,
            Err(error) => {
                return record_refusal(
                    "merge_registry_context_invalid",
                    "internal",
                    format!("attempt registry context: {error}"),
                );
            }
        };
        let request = ports
            .store()
            .get_merge_round(&attempt.consult_id, attempt.round)
            .ok()
            .flatten()
            .and_then(|round| {
                serde_json::from_str::<Vec<ResolvedRequest>>(&round.resolved_requests_json).ok()
            })
            .and_then(|requests| {
                requests
                    .into_iter()
                    .find(|request| request.key == attempt.subject_key)
            });
        let Some(request) = request else {
            return record_refusal(
                "merge_resolved_request_absent",
                "internal",
                format!(
                    "merge round {} has no resolved request for subject {}",
                    attempt.round, attempt.subject_key
                ),
            );
        };
        let mut index = 0usize;
        let mut deferred = Vec::new();
        ingest_consult_gather_final_output_with(
            &context,
            &serde_json::to_string(&request).unwrap_or_default(),
            output,
            |draft| {
                let key = format!("merge-final-json-{index}");
                index += 1;
                self.stage_consult_evidence_draft(
                    ports,
                    &attempt.attempt_id,
                    &key,
                    &context,
                    draft,
                    now,
                )
                .map(|_| ())
            },
            &mut deferred,
        );
        let published = ports
            .store()
            .promote_evidence(&attempt.attempt_id, &attempt.subject_key, now)
            .is_ok_and(|outcome| {
                matches!(
                    outcome,
                    PromotionOutcome::Published(_)
                        | PromotionOutcome::AlreadyPublished(_)
                        | PromotionOutcome::BudgetUnmeetable
                )
            });
        if published {
            self.record_gather_reply_repairs(ports, attempt, &dropped, now);
        }
        published
    }

    /// Once the harvest has succeeded, record each gather decoder repair on the
    /// attempt row so a tolerated contract violation stays visible. The row note
    /// is written only after success: `record_attempt_error` writes once, and an
    /// earlier note would shadow the refusal a failing harvest must record.
    pub fn record_gather_reply_repairs(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        repairs: &[prefrontal_base::gather::reply::GatherReplyRepair],
        now: i64,
    ) {
        if repairs.is_empty() {
            return;
        }
        for repair in repairs {
            if let prefrontal_base::gather::reply::GatherReplyRepair::DroppedOmissionField {
                ..
            } = repair
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: gather reply for {} carried an unknown field on an omission; dropped it instead of refusing the reply",
                    attempt.attempt_id
                );
            }
        }
        let note = prefrontal_base::gather::reply::gather_reply_repair_note(repairs);
        if let Err(error) =
            ports
                .store()
                .record_attempt_error(&attempt.attempt_id, &note.to_string(), now)
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: could not record the gather reply repairs for {}: {error}",
                attempt.attempt_id
            );
        }
    }

    pub fn harvest_consult_synthesis(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: &str,
        now: i64,
    ) -> bool {
        let Some(narrative) = parse_consult_json(text) else {
            // Not JSON at all is the same definitive model failure as a parsed reply
            // the decoder refuses (below): record it with the permanent class so the
            // cancel-grace resolver re-enters the phase ladder. Returning bare false
            // here left the attempt without an error, and the resolver replayed the
            // frozen payload at the same strike.
            let head: String = text.chars().take(400).collect();
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] synthesize attempt {} reply was not JSON ({} bytes)",
                attempt.attempt_id,
                text.len()
            );
            let error_json = json!({
                "code": "synthesizer_output_unparseable",
                "class": "permanent",
                "message": format!("synthesize reply was not JSON ({} bytes); head: {head}", text.len()),
            })
            .to_string();
            if let Err(error) =
                ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &error_json, now)
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: could not record the synthesize parse failure for {}: {error}",
                    attempt.attempt_id
                );
            }
            return false;
        };
        let Some(frozen) = attempt
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        else {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: synthesize attempt {} has no frozen assessment to merge into",
                attempt.attempt_id
            );
            return false;
        };
        let result = match merge_aggregator_narrative(&frozen, &narrative) {
            Ok(result) => result,
            Err(reason) => {
                // A parsed reply the decoder refuses is a definitive model failure for
                // this payload, not a substrate hiccup. Record it with a permanent class so
                // the cancel-grace resolver re-enters the phase ladder instead of replaying
                // the frozen payload: a live opus-5 synthesize replayed twelve identical
                // grace replacements over two hours, each one refused here in silence.
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] synthesize attempt {} refused by the decoder reason_bytes={}",
                    attempt.attempt_id, reason.len()
                );
                let error_json = json!({
                    "code": "synthesizer_output_invalid",
                    "class": "permanent",
                    "message": reason,
                })
                .to_string();
                if let Err(error) =
                    ports
                        .store()
                        .record_attempt_error(&attempt.attempt_id, &error_json, now)
                {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: could not record the synthesize decoder refusal for {}: {error}",
                        attempt.attempt_id
                    );
                }
                return false;
            }
        };
        ports
            .store()
            .record_synthesis_result(&attempt.attempt_id, &result.to_string(), false, now)
            .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(())))
    }

    pub fn harvest_consult_gather_final_json(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: &str,
        now: i64,
    ) -> bool {
        let (output, dropped) = match parse_gather_final_output_with_repairs(text) {
            Ok(decoded) => decoded,
            Err(error) => {
                // Same shape as the synthesize arm above: a reply the decoder
                // refuses is a definitive failure for this payload, recorded
                // with its cause so the cancel-grace resolver re-enters the
                // ladder and the record names what was refused instead of
                // reading as a run that produced nothing.
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult gather final JSON was invalid for {} reply_bytes={}",
                    attempt.attempt_id,
                    text.len()
                );
                let error_json = json!({
                    "code": "gather_output_invalid",
                    "class": "permanent",
                    "message": error.to_string(),
                    "rejected_text": text,
                })
                .to_string();
                if let Err(store_error) =
                    ports
                        .store()
                        .record_attempt_error(&attempt.attempt_id, &error_json, now)
                {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: could not record the gather decoder refusal for {}: {store_error}",
                        attempt.attempt_id
                    );
                }
                return false;
            }
        };
        let context = match consult_gather_registry_context(attempt) {
            Ok(context) => context,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult gather context was invalid for {}: {error}",
                    attempt.attempt_id
                );
                return false;
            }
        };
        let consult = match ports.store().get_consult(&attempt.consult_id) {
            Ok(Some(consult)) => consult,
            Ok(None) => return false,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult gather row read failed for {}: {error}",
                    attempt.attempt_id
                );
                return false;
            }
        };
        let request = serde_json::from_str::<Value>(&consult.prompt_json)
            .ok()
            .and_then(|value| {
                value
                    .get("prompt")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default();
        let mut index = 0usize;
        let mut deferred_omissions = Vec::new();
        let mut attempts = Vec::new();
        let record_attempts = consult.kind == ConsultKind::Spec;
        ingest_consult_gather_final_output_with(
            &context,
            &request,
            output,
            |draft| {
                let tool_call_key = format!("final-json-{index}");
                index += 1;
                let snippet = if record_attempts {
                    match &draft.payload {
                        EvidencePayload::Snippet(snippet) => Some(format!(
                            "{}:{}-{}",
                            snippet.path, snippet.start_line, snippet.end_line
                        )),
                        EvidencePayload::Omission(omission) => {
                            attempts.push(json!({"citation":omission.what,"reason":omission.why,"detail":omission.detail}));
                            None
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                let result = self
                    .stage_consult_evidence_draft(
                        ports,
                        &attempt.attempt_id,
                        &tool_call_key,
                        &context,
                        draft,
                        now,
                    )
                    .map(|_| ());
                if let (Some(citation), Err(error)) = (snippet, &result) {
                    attempts.push(json!({"citation":citation,"reason":"snippet_rejected","detail":error.to_string()}));
                }
                result
            },
            &mut deferred_omissions,
        );
        let promoted = if attempts.is_empty() {
            ports
                .store()
                .promote_evidence(&attempt.attempt_id, "gather", now)
        } else {
            let mut note = if dropped.is_empty() {
                json!({"code":"gather_completed_empty"})
            } else {
                prefrontal_base::gather::reply::gather_reply_repair_note(&dropped)
            };
            note["gatherAttempts"] = json!(attempts);
            ports
                .store()
                .promote_gather_with_empty_diagnostics(&attempt.attempt_id, &note, now)
        };
        match promoted {
            Ok(PromotionOutcome::Published(_)) | Ok(PromotionOutcome::AlreadyPublished(_)) => {
                self.record_gather_reply_repairs(ports, attempt, &dropped, now);
                true
            }
            Ok(PromotionOutcome::BudgetUnmeetable) => {
                self.record_gather_reply_repairs(ports, attempt, &dropped, now);
                true
            }
            Ok(PromotionOutcome::AmbiguousToolCalls) | Ok(PromotionOutcome::Fenced) => false,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: gather harvester failed for {}: {error}",
                    attempt.attempt_id
                );
                false
            }
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn llm_runner_consumer_runtime_record_broca_error_cooldown(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        error: &Value,
        now: i64,
    ) -> bool {
        self.capture_consult_cooldown_sources(ports, attempt, Some(error), now)
            .await
            .is_some()
    }
}

/// Attempt error recorded when Broca reports a consult run ended in error but no
/// provider error text reached this module. It names a substrate failure, never a
/// defect in the model's output, so it must not join the model-refusal codes.
pub const RUN_ENDED_IN_ERROR: &str = "run_ended_in_error";

/// Attempt error recorded when a consult run's last model step was cut at the
/// output limit and left no usable reply (its whole allowance went, often to
/// reasoning, or the answer stops mid-word). The model's answer never existed,
/// so the code is neither a malformed reply nor a provider refusal: the phase's
/// driver moves the work to another model instead of re-asking this one.
pub const OUTPUT_TRUNCATED: &str = "output_truncated";

/// The recovery re-arm site for a settled consult or spec attempt reply. Both the reply
/// harvest and the provider-refusal settlement re-arm through here, so each site is named
/// once.
pub fn consult_attempt_reply_rearm_site(
    kind: prefrontal_core::consult::ConsultKind,
) -> prefrontal_base::schedule_driver_contract::RecoveryRearmSite {
    match kind {
        prefrontal_core::consult::ConsultKind::Spec => {
            prefrontal_base::schedule_driver_contract::RecoveryRearmSite::SpecAttemptReply
        }
        _ => prefrontal_base::schedule_driver_contract::RecoveryRearmSite::ConsultAttemptReply,
    }
}

/// Key in an attempt's error record naming what the attempt's `rejected_text` holds:
/// `"reasoning"` when the run left no answer text and the stored text is the model's
/// thinking, `"answer"` when it is the reply itself.
pub const REJECTED_TEXT_KIND_KEY: &str = "rejected_text_kind";

/// True when a length-finished reply is cut off rather than a finished answer.
///
/// A model that hits its output ceiling mid-JSON leaves an unclosed fence or an
/// unclosed string. That text is not a reply the decoder can use, and recording it
/// as unparseable retries the same ceiling. A finished object, fenced or bare, is
/// a real answer even when the run also reports length.
pub fn reply_text_is_cut_off(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.starts_with("```") && !trimmed.ends_with("```") {
        return true;
    }
    let body = trimmed
        .strip_prefix("```json")
        .or_else(|| trimmed.strip_prefix("```"))
        .map(|rest| rest.trim_start_matches(|ch: char| ch == '`' || ch.is_whitespace()))
        .unwrap_or(trimmed);
    let body = body.strip_suffix("```").unwrap_or(body);
    json_string_left_open(body)
}

/// Whether `text` ends inside a JSON string literal. An unescaped quote toggles
/// the string; a backslash escapes the next character, including a quote.
fn json_string_left_open(text: &str) -> bool {
    let mut in_string = false;
    let mut escaped = false;
    for ch in text.chars() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
        } else if ch == '"' {
            in_string = true;
        }
    }
    in_string
}
