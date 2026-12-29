//! Campaign specification reply harvesting.

use super::mint::{check_owner_candidate_fence_citations, resolve_mint_integration_commit};
use super::*;
use crate::gather_evidence::runtime::evidence_drift_context_with;
use crate::seat_record::{merge, SeatRecordTool};
use prefrontal_core::campaign::spec::{
    OWNER_REPLACEMENT_PROTECTED, RULING_FOLD_GUARD, RULING_MOVE_GUARD, RULING_UNREVISED_SECTIONS,
};
use prefrontal_core_store::AlfonsoCoreStore;

impl CampaignService {
    pub fn harvest_spec_slice_plan_reask(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        report_folder: &Path,
        text: Option<&str>,
        now: i64,
    ) -> bool {
        let reject_error = |error: &str, rejected_text: Option<&str>| {
            ports
                .store()
                .reject_llm_attempt_reply(&attempt.attempt_id, error, rejected_text, now)
                .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(_)))
        };
        let reject = |code: &str, detail: String, rejected_text: Option<&str>| {
            let error = json!({ "code": code, "detail": detail }).to_string();
            reject_error(&error, rejected_text)
        };
        let Some(text) = text else {
            return reject(
                SLICE_PLAN_ABSENT,
                "slice-plan re-ask returned no text".into(),
                None,
            );
        };
        let Some(value) = parse_consult_json(text) else {
            return reject(
                SLICE_PLAN_ABSENT,
                format!("slice-plan re-ask was not JSON ({} bytes)", text.len()),
                Some(text),
            );
        };
        let campaign = match ports.store().get_campaign(&attempt.consult_id) {
            Ok(Some(campaign)) => campaign,
            Ok(None) => {
                return reject(
                    "mechanical_validation_rejected",
                    "slice-plan re-ask lost its campaign execution record".into(),
                    Some(text),
                )
            }
            Err(error) => {
                return reject(
                    "mechanical_validation_rejected",
                    format!("slice-plan re-ask could not read campaign execution: {error}"),
                    Some(text),
                )
            }
        };
        let (caps, append_only_files) = match stored_spec_document(&campaign).and_then(|document| {
            prefrontal_core::campaign::spec::validated_append_only_files(
                &document.append_only_files,
            )
            .map(|paths| (document.plan_caps(), paths))
            .map_err(ManagerOpError::invalid)
        }) {
            Ok(paths) => paths,
            Err(error) => {
                return reject("mechanical_validation_rejected", error.message, Some(text))
            }
        };
        let execution = spec_slice_plan_execution(&campaign);
        match mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
            &value,
            &attempt.attempt_id,
            0,
            caps,
            execution,
            &append_only_files,
        ) {
            MintSlicePlanOutcome::Reask(absent) | MintSlicePlanOutcome::Park(absent) => {
                reject(absent.code, absent.detail, Some(text))
            }
            MintSlicePlanOutcome::Rejected { plan, rejection } => {
                let Ok(Some(snapshot)) = ports.store().get_consult_snapshot(&attempt.consult_id)
                else {
                    return reject(
                        "mechanical_validation_rejected",
                        format!(
                            "{}; rejected slice-plan re-ask lost its consult snapshot",
                            rejection.detail
                        ),
                        Some(text),
                    );
                };
                if let Some(original) = snapshot
                    .synthesis_result
                    .as_ref()
                    .and_then(|result| serde_json::from_str::<Value>(&result.result_json).ok())
                    .and_then(|value| {
                        serde_json::from_value::<SpecSlicePlan>(value["slice_plan"].clone()).ok()
                    })
                {
                    if let Some(detail) = spec_slice_plan_cap_regression(&original, &plan) {
                        return reject(SLICE_PLAN_CAP_REGRESSED, detail, Some(text));
                    }
                }
                // When the synthesis plan was itself rejected, this re-ask was its
                // one machine retry: the synthesize drive parks next, showing both
                // rejections under the first one's ask. Parking here too would open
                // a second ask keyed on this reply's classes.
                let original_plan_rejected = snapshot
                    .synthesis_result
                    .as_ref()
                    .and_then(|result| serde_json::from_str::<Value>(&result.result_json).ok())
                    .is_some_and(|value| {
                        matches!(
                            mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
                                &value,
                                "reask-origin",
                                1,
                                caps,
                                execution,
                                &append_only_files,
                            ),
                            MintSlicePlanOutcome::Rejected { .. }
                        )
                    });
                if !original_plan_rejected {
                    let _ = self.park_spec_slice_plan_rejected(
                        ports,
                        &snapshot,
                        report_folder,
                        &rejection,
                    );
                }
                reject_error(&rejection.attempt_error_json(), Some(text))
            }
            MintSlicePlanOutcome::Present(plan) => {
                let Ok(Some(snapshot)) = ports.store().get_consult_snapshot(&attempt.consult_id)
                else {
                    return reject(
                        SLICE_PLAN_ABSENT,
                        "slice-plan re-ask lost its consult snapshot".into(),
                        Some(text),
                    );
                };
                let Ok(campaign) =
                    self.ensure_campaign_lease(ports, &snapshot.consult.consult_id, now)
                else {
                    return reject(
                        SLICE_PLAN_ABSENT,
                        "slice-plan re-ask could not take a campaign lease".into(),
                        Some(text),
                    );
                };
                // The reply must settle before the phase advance fences its attempt out.
                // Its plan belongs to the campaign, not the earlier merge's synthesis row.
                let parked = ports.store().park_spec_mint_pending_with_attempt(
                    &ParkSpecMintPendingInput {
                        campaign_id: attempt.consult_id.clone(),
                        expected_generation: campaign.lease_generation,
                        expected_phase_epoch: snapshot.consult.phase_epoch,
                        slice_plan_json: serde_json::to_string(&plan)
                            .expect("slice plan serializes"),
                        now,
                    },
                    Some(&attempt.attempt_id),
                );
                match parked {
                    Ok(MutationOutcome::Applied | MutationOutcome::ExistingIdentical) => true,
                    Ok(_) => reject(
                        SLICE_PLAN_ABSENT,
                        "slice-plan re-ask could not settle mint pending".into(),
                        Some(text),
                    ),
                    Err(error) => reject(
                        SLICE_PLAN_ABSENT,
                        format!("slice-plan re-ask could not park mint: {error}"),
                        Some(text),
                    ),
                }
            }
        }
    }

    pub fn harvest_spec_member(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: Option<&str>,
        text_is_reasoning: bool,
        now: i64,
    ) -> bool {
        Self::harvest_spec_member_from_store(ports.store(), attempt, text, text_is_reasoning, now)
    }

    pub(crate) fn harvest_spec_member_from_store(
        store: &AlfonsoCoreStore,
        attempt: &LlmAttemptRecord,
        text: Option<&str>,
        text_is_reasoning: bool,
        now: i64,
    ) -> bool {
        let Some(text) = text else {
            return false;
        };
        let Some(rows) = merge::closed_items(store, attempt, SeatRecordTool::Finding, now) else {
            return false;
        };
        let Some(value) = (!text_is_reasoning)
            .then(|| parse_consult_json(text))
            .flatten()
        else {
            let mut error = json!({
                "code": "member_reply_unparseable",
                "detail": if text_is_reasoning { "the run produced reasoning, not an answer" } else { "spec member reply contains no JSON object" },
            });
            // The run left no answer text, only its reasoning; the stored text is that.
            if text_is_reasoning {
                error[crate::consult::harvest::REJECTED_TEXT_KIND_KEY] = json!("reasoning");
            }
            let error = error.to_string();
            return store
                .reject_llm_attempt_reply(&attempt.attempt_id, &error, Some(text), now)
                .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(_)));
        };
        let mut reply = match serde_json::from_value::<SpecMemberReply>(value.clone()) {
            Ok(reply) => reply,
            Err(error) => {
                let encoded = json!({
                    "code": "member_reply_schema",
                    "detail": format!(
                        "{error}; actual reply top-level shape: {}",
                        json_top_level_shape(&value)
                    ),
                })
                .to_string();
                return store
                    .reject_llm_attempt_reply(&attempt.attempt_id, &encoded, Some(text), now)
                    .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(_)));
            }
        };
        for finding in &mut reply.findings {
            finding.stamp_missing_detail(&attempt.subject_key);
        }
        let Some(merged) = merge::merge_for_reply(attempt, &rows, reply.findings, |finding| {
            finding.id.as_deref()
        }) else {
            return false;
        };
        reply.findings = merged;
        if let Err(error) = reply.validate() {
            let encoded = json!({"code": "member_reply_invalid", "detail": error}).to_string();
            return store
                .reject_llm_attempt_reply(&attempt.attempt_id, &encoded, Some(text), now)
                .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(_)));
        }
        let Ok(serialized) = serde_json::to_string(&reply) else {
            return false;
        };
        store
            .record_member_verdict(
                &attempt.attempt_id,
                &attempt.subject_key,
                &serialized,
                &json!({"schema": SPEC_MEMBER_REPLY_SCHEMA_V1}).to_string(),
                now,
            )
            .is_ok_and(|outcome| matches!(outcome, FenceOutcome::Applied(())))
    }

    /// Harvest the ruling application pass. The reply is decoded exactly like a round
    /// merge reply; the tool-carried bodies pass the same emission postcondition and
    /// fold guards, with no findings and no prior round (nothing is settled yet).
    /// The rulings section is never taken from the reply. Every refusal leaves the
    /// attempt failed; the phase driver retries decode errors and parks application
    /// refusals behind an owner decision.
    pub fn harvest_spec_ruling_application(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        report_folder: &Path,
        text: Option<&str>,
        now: i64,
    ) -> bool {
        let record_error = |code: &str, detail: String| {
            let error = json!({"code": code, "detail": detail}).to_string();
            let _ = ports
                .store()
                .record_attempt_error(&attempt.attempt_id, &error, now);
            false
        };
        let reject_reply = |code: &str, detail: String, rejected_text: &str| {
            let error = json!({"code": code, "detail": detail}).to_string();
            match ports.store().reject_llm_attempt_reply(
                &attempt.attempt_id,
                &error,
                Some(rejected_text),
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
        };
        let Some(text) = text else {
            return record_error(
                "aggregator_reply_empty",
                "no reply text harvested".to_string(),
            );
        };
        let value: Value = match decode_spec_merge_reply_json(text) {
            Ok(value) => value,
            Err(error) => {
                return reject_reply(
                    "aggregator_reply_unparseable",
                    format!("aggregator reply is not one JSON object: {error}"),
                    text,
                );
            }
        };
        let reply = match serde_json::from_value::<SpecAggregatorReply>(value.clone()) {
            Ok(reply) => reply,
            Err(error) => {
                return reject_reply(
                    "aggregator_reply_schema",
                    format!(
                        "{error}; actual reply top-level shape: {}",
                        json_top_level_shape(&value)
                    ),
                    text,
                );
            }
        };
        if let Err(error) = reply.validate() {
            return reject_reply("aggregator_reply_invalid", error, text);
        }
        let campaign = match ports.store().get_campaign(&attempt.consult_id) {
            Ok(Some(campaign)) => campaign,
            Ok(None) => return false,
            Err(error) => {
                return record_error("aggregator_store_read_failed", format!("campaign: {error}"));
            }
        };
        let document = match serde_json::from_str::<SpecDocument>(&campaign.spec_document_json) {
            Ok(document) => document,
            Err(error) => {
                return record_error("aggregator_store_read_failed", format!("document: {error}"));
            }
        };
        let plan = match self.spec_refire_application_plan(ports, &campaign, &document) {
            Ok(plan) => plan,
            Err(reason) => return reject_reply("replace_section_format", reason, text),
        };
        if let Err(error) = reply.validate_ruling_dispositions(&plan.ordinary_ids) {
            return reject_reply("aggregator_reply_schema", error, text);
        }
        let demanded = spec_ruling_items(&plan.ordinary)
            .into_iter()
            .filter(|item| {
                spec_ruling_demands_change(&item.text, &document)
                    || plan.dispositions.contains_key(&item.id)
            })
            .map(|item| item.id)
            .collect::<BTreeSet<_>>();
        let mut refused = reply.ruling_supersession_refusals(&plan.ordinary_ids);
        refused.extend(plan.ordinary_ids.iter().filter_map(|id| {
            let disposition = &reply.ruling_dispositions[id];
            (demanded.contains(id) && disposition.not_applied_reason().is_some())
                .then(|| format!("{id}: {disposition}"))
        }));
        if !refused.is_empty() {
            return reject_reply("ruling_application_refused", refused.join("; "), text);
        }
        let baseline = plan.apply(&document);
        let is_rulings = |section: &str| spec_section_key(section) == SPEC_REFIRE_RULINGS_SECTION;
        let selected_sections = reply
            .revised_sections
            .iter()
            .filter(|section| !is_rulings(section))
            .cloned()
            .collect::<Vec<_>>();
        if selected_sections.iter().any(|section| {
            plan.replacements
                .keys()
                .any(|key| spec_section_key(key) == spec_section_key(section))
        }) {
            return reject_reply(
                OWNER_REPLACEMENT_PROTECTED,
                "the aggregator selected a mechanically replaced section".to_string(),
                text,
            );
        }
        let unrevised_sections = reply
            .unrevised_sections
            .iter()
            .filter(|(section, _)| !is_rulings(section))
            .map(|(section, reason)| (section.clone(), reason.clone()))
            .collect::<BTreeMap<_, _>>();
        // A no-change marker is metadata, not prose to fold into the document.
        // It can only retain an existing section and cannot excuse a selected
        // rewrite or create a new section that the rulings require.
        for section in unrevised_sections.keys() {
            if !baseline
                .sections
                .keys()
                .any(|name| name.eq_ignore_ascii_case(section))
                || selected_sections
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(section))
            {
                return reject_reply(RULING_UNREVISED_SECTIONS, format!("unrevised_sections guard: `{section}` must name an existing section outside revised_sections"), text);
            }
        }
        let emission_snapshot =
            match self.load_spec_merge_emission_snapshot(ports, &attempt.attempt_id) {
                Ok(emissions) => emissions,
                Err(error) => {
                    return record_error("aggregator_emission_ledger_read_failed", error.message);
                }
            };
        let previous_bodies = baseline.sections.clone();
        let postcondition = check_emission_postcondition(
            &selected_sections,
            &previous_bodies,
            &emission_snapshot,
            &unrevised_sections,
        );
        if postcondition.tool_call_count > postcondition.budget {
            return reject_reply(
                "aggregator_tool_budget_exhausted",
                format!(
                    "emit_section tool budget exceeded: {} calls for {} selected sections (budget {})",
                    postcondition.tool_call_count,
                    selected_sections.len(),
                    postcondition.budget,
                ),
                text,
            );
        }
        if !postcondition.missing_or_unchanged.is_empty() {
            return reject_reply(
                "aggregator_emission_postcondition",
                spec_ruling_emission_refusal(&postcondition.missing_or_unchanged, &plan.ordinary),
                text,
            );
        }
        let selected = selected_sections
            .iter()
            .map(|section| section.trim().to_ascii_lowercase())
            .collect::<BTreeSet<_>>();
        let mut emitted_sections = BTreeMap::new();
        for emission in &emission_snapshot.emissions {
            if !selected.contains(&emission.section_name.trim().to_ascii_lowercase()) {
                continue;
            }
            let canonical_name = document
                .sections
                .keys()
                .find(|name| name.eq_ignore_ascii_case(&emission.section_name))
                .cloned()
                .unwrap_or_else(|| emission.section_name.clone());
            if is_rulings(&canonical_name) {
                continue;
            }
            emitted_sections.insert(canonical_name, emission.body.clone());
        }
        let commentary = emitted_sections
            .iter()
            .filter(|(_, body)| {
                prefrontal_core::campaign::spec::spec_section_is_unchanged_commentary(body)
            })
            .map(|(section, _)| section.as_str())
            .collect::<Vec<_>>();
        if !commentary.is_empty() {
            return reject_reply(
                RULING_UNREVISED_SECTIONS,
                format!(
                    "unrevised_sections guard: no-change commentary emitted as section text for {}",
                    commentary
                        .iter()
                        .map(|section| format!("`{section}`"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                text,
            );
        }
        // No findings and no previous round: nothing is settled, so only the
        // destructive-shrink guard can refuse a rewrite here.
        let fold = baseline.accrete_guarded_delta_ticketed(
            &emitted_sections,
            &BTreeMap::new(),
            &previous_bodies,
            &[],
            None,
            &BTreeSet::new(),
        );
        if let Some(refusal) = fold
            .shrink_suppressed
            .iter()
            .find(|refusal| refusal.reason != "shrink")
        {
            return reject_reply(
                RULING_FOLD_GUARD,
                format!(
                    "{} guard rejected section `{}`",
                    refusal.reason, refusal.section
                ),
                text,
            );
        }
        // A ruling may move most of a section into another one, which the fold's
        // halving guard reads as a destructive shrink. Here the move check below
        // decides instead, by whether the bytes reached another section, so a
        // plain shrink refusal is set aside; a by-reference body stays refused.
        let mut proposed = fold.document.sections.clone();
        for refusal in &fold.shrink_suppressed {
            match emitted_sections.get(&refusal.section) {
                Some(body) if refusal.reason == "shrink" => {
                    proposed.insert(refusal.section.clone(), body.clone());
                }
                _ => eprintln!(
                    "{}",
                    spec_fold_shrink_suppression_log_line(&attempt.consult_id, 0, refusal)
                ),
            }
        }
        // A ruling that moves text must not lose it: a named new section that was
        // never created, or a section that shrank without giving its text to another,
        // leaves that ruling recorded as not applied and the section as it was.
        let checked =
            spec_ruling_application_move_check(&plan.ordinary, &previous_bodies, &proposed);
        let not_applied = checked.reason();
        if let Some(reason) = not_applied {
            return reject_reply(RULING_MOVE_GUARD, reason, text);
        }
        let mut stored = fold.document;
        stored.sections = checked.sections;
        if let Some(reason) = spec_ruling_budget_failure(&document, &stored) {
            return reject_reply(FOLD_OVER_BUDGET, reason, text);
        }
        let applied_sections = stored
            .sections
            .iter()
            .filter(|(section, body)| document.sections.get(*section) != Some(*body))
            .map(|(section, _)| section.clone())
            .collect::<Vec<_>>();
        let document_json = match serde_json::to_string(&stored) {
            Ok(json) => json,
            Err(error) => {
                return record_error("aggregator_reply_serialize_failed", error.to_string())
            }
        };
        let mut dispositions = plan
            .dispositions
            .iter()
            .map(|(id, disposition)| (id.clone(), json!(disposition)))
            .collect::<BTreeMap<_, _>>();
        let mut reasons = BTreeMap::new();
        for id in &plan.ordinary_ids {
            let disposition = &reply.ruling_dispositions[id];
            if let Some(reason) = disposition.not_applied_reason() {
                dispositions.insert(id.clone(), json!("unchanged"));
                reasons.insert(id.clone(), reason.trim().to_string());
            } else {
                dispositions.insert(id.clone(), json!(disposition));
            }
        }
        let ledger = json!({"ruling_dispositions": dispositions, "ruling_reasons": reasons});
        let report_path = spec_ruling_application_report_path(report_folder, &attempt.consult_id);
        if let Err(error) = self.stage_spec_ruling_application_report(
            ports,
            &report_path,
            &campaign,
            &document,
            &stored,
            &ledger,
        ) {
            return record_error("ruling_application_report_failed", error.message);
        }
        match ports.store().settle_spec_ruling_application_with_ledger(
            &attempt.consult_id,
            &attempt.attempt_id,
            attempt.phase_epoch,
            &document_json,
            &applied_sections,
            None,
            &ledger.to_string(),
            now,
        ) {
            Ok(SpecRulingApplicationSettle::Applied) => {
                // Failure leaves a complete candidate artifact. The phase driver
                // retries finalization before releasing panel or generation work.
                if let Err(error) = finalize_spec_ruling_application_report(
                    &report_path,
                    &attempt.consult_id,
                    false,
                ) {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: {}", error.message);
                }
                true
            }
            Ok(outcome) => record_error(
                "ruling_application_settle_lost",
                format!("the campaign no longer accepts this pass's document: {outcome:?}"),
            ),
            Err(error) => record_error("ruling_application_settle_failed", error.to_string()),
        }
    }

    pub fn harvest_spec_mint_only_aggregator(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: Option<&str>,
        now: i64,
    ) -> bool {
        let Ok(Some(snapshot)) = ports.store().get_consult_snapshot(&attempt.consult_id) else {
            return false;
        };
        let result = text
            .and_then(parse_consult_json)
            .filter(Value::is_object)
            .unwrap_or_else(|| {
                json!({
                    "slice_plan": Value::Null,
                    "mint_only_generation_error": "the only aggregator leg returned no JSON object"
                })
            });
        self.settle_spec_mint_only_generation(ports, &snapshot, attempt, result, now)
            .unwrap_or(false)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn harvest_spec_aggregator(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: Option<&str>,
        output_tokens: Option<i64>,
        now: i64,
    ) -> bool {
        // Keep the existing synchronous fixture API without blocking a Tokio
        // worker on a runtime entered from the same thread.
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(self.harvest_spec_aggregator_with_state(
                            ports,
                            attempt,
                            text,
                            output_tokens,
                            None,
                            now,
                        ))
                })
                .join()
                .unwrap()
        })
    }

    pub async fn harvest_spec_aggregator_with_state(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: Option<&str>,
        output_tokens: Option<i64>,
        run_state: Option<LlmRunnerLineageRunState>,
        now: i64,
    ) -> bool {
        if !crate::spec::is_spec_aggregator_merge(
            ConsultKind::Spec,
            attempt.phase,
            &attempt.subject_key,
        ) {
            return false;
        }
        // Rejections here fall into the cancellation ladder, whose terminal
        // error reads "no_output" unless the attempt records the real reason.
        let reject = |code: &str, detail: String| {
            let error = json!({"code": code, "detail": detail}).to_string();
            let _ = ports
                .store()
                .record_attempt_error(&attempt.attempt_id, &error, now);
            false
        };
        let reject_reply = |code: &str, detail: String, rejected_text: &str| {
            let error = json!({"code": code, "detail": detail}).to_string();
            match ports.store().reject_llm_attempt_reply(
                &attempt.attempt_id,
                &error,
                Some(rejected_text),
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
        };
        let _ = output_tokens;
        if run_state == Some(LlmRunnerLineageRunState::Cancelled) {
            let error = json!({"code":"aggregator_run_cancelled", "detail":"The runner cancelled before returning a final reply"}).to_string();
            let _ = ports
                .store()
                .record_attempt_error(&attempt.attempt_id, &error, now);
            return false;
        }
        let Some(text) = text else {
            let error = json!({
                "code": "aggregator_reply_empty",
                "detail": "no reply text harvested",
            })
            .to_string();
            let _ = ports
                .store()
                .record_attempt_error(&attempt.attempt_id, &error, now);
            return false;
        };
        // A chair_supply correction attempt replies with the corrected id list alone.
        // The list is merged into the rejected reply of the attempt before it, and that
        // earlier attempt's emitted sections are harvested, as if it had returned them.
        let corrected_reply;
        let mut emission_attempt_id = attempt.attempt_id.clone();
        let text = match self.spec_chair_supply_correction_predecessor(ports, attempt) {
            Ok(Some(predecessor)) => match spec_merge_chair_supply_correction(&predecessor, text) {
                Ok(merged) => {
                    emission_attempt_id = predecessor.attempt_id.clone();
                    corrected_reply = merged;
                    corrected_reply.as_str()
                }
                Err(detail) => {
                    return reject_reply(SPEC_CHAIR_SUPPLY_CORRECTION_INVALID_CODE, detail, text);
                }
            },
            Ok(None) => text,
            Err(error) => return reject("aggregator_attempt_read_failed", error.message),
        };
        // The reply is deliberately strict. JSON embedded in prose can carry a
        // section body outside the tool ledger, so it is not a valid merge reply.
        // The one tolerance is a reply that is a single fenced object and nothing
        // else; see decode_spec_merge_reply_json.
        let value: Value = match decode_spec_merge_reply_json(text) {
            Ok(value) => value,
            Err(error) => {
                return reject_reply(
                    "aggregator_reply_unparseable",
                    format!("aggregator reply is not one JSON object: {error}"),
                    text,
                );
            }
        };
        let mut reply = match serde_json::from_value::<SpecAggregatorReply>(value.clone()) {
            Ok(reply) => reply,
            Err(error) => {
                let encoded = json!({
                    "code": "aggregator_reply_schema",
                    "detail": format!(
                        "{error}; actual reply top-level shape: {}",
                        json_top_level_shape(&value)
                    ),
                })
                .to_string();
                match ports.store().reject_llm_attempt_reply(
                    &attempt.attempt_id,
                    &encoded,
                    Some(text),
                    now,
                ) {
                    Ok(FenceOutcome::Applied(_)) => return true,
                    Ok(FenceOutcome::Lost) | Err(_) => {
                        let _ =
                            ports
                                .store()
                                .record_attempt_error(&attempt.attempt_id, &encoded, now);
                        return false;
                    }
                }
            }
        };
        if let Err(error) = reply.validate() {
            return reject_reply("aggregator_reply_invalid", error, text);
        }
        let snapshot = match ports.store().get_consult_snapshot(&attempt.consult_id) {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return false,
            Err(error) => {
                let encoded = json!({
                    "code": "aggregator_store_read_failed",
                    "detail": format!("snapshot: {error}"),
                })
                .to_string();
                let _ = ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &encoded, now);
                return false;
            }
        };
        let campaign = match ports.store().get_campaign(&attempt.consult_id) {
            Ok(Some(campaign)) => campaign,
            Ok(None) => return false,
            Err(error) => {
                let encoded = json!({
                    "code": "aggregator_store_read_failed",
                    "detail": format!("campaign: {error}"),
                })
                .to_string();
                let _ = ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &encoded, now);
                return false;
            }
        };
        let rounds = match ports.store().list_spec_rounds(&campaign.campaign_id) {
            Ok(rounds) => rounds,
            Err(error) => {
                let encoded = json!({
                    "code": "aggregator_round_history_read_failed",
                    "detail": error.to_string(),
                })
                .to_string();
                let _ = ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &encoded, now);
                return false;
            }
        };
        let previous_round = (snapshot.consult.round > 0)
            .then(|| {
                rounds
                    .iter()
                    .find(|round| round.round == snapshot.consult.round - 1)
            })
            .flatten();
        let previous_findings = previous_round.as_ref().and_then(|record| {
            serde_json::from_str::<Vec<SpecFinding>>(&record.findings_json).ok()
        });
        // The fold below starts from the stored document. One that does not decode
        // refuses the harvest and is left as stored: folding onto an empty document
        // would overwrite it, dropping its sections and its mint policy.
        let persisted = match stored_spec_document(&campaign) {
            Ok(document) => document,
            Err(error) => return reject("aggregator_fold_unreadable", error.message),
        };
        let append_only_files = match prefrontal_core::campaign::spec::validated_append_only_files(
            &persisted.append_only_files,
        ) {
            Ok(paths) => paths,
            Err(error) => return reject("mechanical_validation_rejected", error),
        };
        let mint = persisted.mint;
        // Reapply the immutable draft before folding so the first merge round
        // has the complete frame even when the store's seed was partial.
        let mut document = match campaign
            .spec_draft_path
            .as_deref()
            .zip(campaign.spec_draft_digest.as_deref())
            .map(|(path, digest)| {
                self.validated_spec_draft_snapshot(
                    ports,
                    &snapshot.consult.consult_id,
                    &snapshot.consult.caller_directory,
                    path,
                    Some(digest),
                    false,
                )
            }) {
            Some(Ok(draft)) => spec_document_from_draft(&draft).accrete(&persisted.sections),
            Some(Err(_)) | None => persisted,
        };
        // Draft hydration repairs missing section bodies, not campaign policy.
        // In particular an older draft frame must not remove a durable owner hold.
        document.mint = mint;
        let previous_bodies = document.sections.clone();
        let mut member_findings = Vec::new();
        let mut member_ids = Vec::new();
        for verdict in snapshot
            .member_verdicts
            .iter()
            .filter(|verdict| verdict.round == snapshot.consult.round)
        {
            if let Ok(member) = serde_json::from_str::<SpecMemberReply>(&verdict.verdict_json) {
                for (index, mut finding) in member.findings.into_iter().enumerate() {
                    finding.stamp_missing_detail(&verdict.member_key);
                    member_findings.push(finding);
                    member_ids.push(spec_member_finding_id(&verdict.member_key, index));
                }
            }
        }
        recover_spec_aggregator_details(&mut reply.findings, &member_findings, &member_ids);
        let aggregator_producer = format!(
            "{}/{}",
            attempt.subject_key,
            frozen_attempt_route_key(attempt).unwrap_or_else(|| "unknown model".to_string())
        );
        for finding in &mut reply.findings {
            finding.stamp_missing_detail(&aggregator_producer);
        }
        // The round ledger counts member findings and the aggregator's own new
        // findings. Aggregator entries that restate a member finding by its stamped
        // id stay in the raw reply but not in the ledger, counts, or trajectory.
        let (own_findings, own_positions) =
            split_aggregator_restatements(&reply.findings, &member_ids);
        if let Some(raw) = reply.convergence_assessment.as_mut() {
            remap_own_chair_supply_citations(raw, &reply.findings, &own_positions);
        }
        raise_cited_restatements(
            reply.convergence_assessment.as_ref(),
            &reply.findings,
            &own_positions,
            &mut member_findings,
            &member_ids,
        );
        let mut counts = prefrontal_core::campaign::SpecFindingCounts::default();
        let mut findings = Vec::new();
        let mut finding_stamped_ids = Vec::new();
        for finding in own_findings {
            counts.increment(finding.category, finding.blocking);
            findings.push(finding);
            finding_stamped_ids.push(None);
        }
        for (finding, id) in member_findings.into_iter().zip(member_ids) {
            counts.increment(finding.category, finding.blocking);
            findings.push(finding);
            finding_stamped_ids.push(Some(id));
        }
        let known_sections = document.sections.keys().cloned().collect::<Vec<_>>();
        {
            let prefix = match self.spec_owner_loop_trajectory_prefix(
                ports,
                &campaign.campaign_id,
                snapshot.consult.round,
            ) {
                Ok(prefix) => prefix,
                Err(error) => {
                    let encoded = json!({
                        "code": "owner_loop_trajectory_read_failed",
                        "detail": error.message,
                    })
                    .to_string();
                    let _ = ports
                        .store()
                        .record_attempt_error(&attempt.attempt_id, &encoded, now);
                    return false;
                }
            };
            let owner_assessment = match parse_owner_loop_assessment(
                reply.convergence_assessment.as_ref(),
                &prefix,
                &findings,
                &finding_stamped_ids,
                &known_sections,
            ) {
                Ok(context) => context.assessment,
                Err(reason) if attempt.attempt_n == 1 => {
                    // When the chair_supply ids are the only thing wrong, the merge
                    // itself stands: re-ask for the id list alone and keep the emitted
                    // sections, instead of regenerating the whole fold.
                    let chair_supply_correction = spec_chair_supply_only_correction(
                        reply.convergence_assessment.as_ref(),
                        &prefix,
                        &findings,
                        &finding_stamped_ids,
                        &own_positions,
                        &known_sections,
                        &reason,
                    );
                    if let Err(error) = self.record_owner_loop_reask_after_invalid_assessment(
                        ports,
                        &campaign.campaign_id,
                        snapshot.consult.round,
                        prefix,
                        &findings,
                        &known_sections,
                        reply.convergence_assessment.as_ref(),
                        &reason,
                        now,
                    ) {
                        let encoded = json!({
                            "code": "owner_loop_decision_write_failed",
                            "detail": error.message,
                        })
                        .to_string();
                        let _ =
                            ports
                                .store()
                                .record_attempt_error(&attempt.attempt_id, &encoded, now);
                        return false;
                    }
                    let encoded = match chair_supply_correction {
                        Some(prompt) => json!({
                            "code": SPEC_CHAIR_SUPPLY_REASK_CODE,
                            "detail": reason,
                            "prompt": prompt,
                        }),
                        None => json!({
                            "code": "aggregator_assessment_reask",
                            "detail": reason,
                        }),
                    }
                    .to_string();
                    let _ = ports.store().reject_llm_attempt_reply(
                        &attempt.attempt_id,
                        &encoded,
                        Some(text),
                        now,
                    );
                    return false;
                }
                Err(reason) => {
                    let current_count = cluster_blocking_findings(
                        &findings,
                        known_sections.iter().map(String::as_str),
                    )
                    .len() as u32;
                    let mut trajectory = prefix.clone();
                    trajectory.push(current_count);
                    let fallback = ConvergenceAssessment {
                        trajectory,
                        novelty_rate: 0.0,
                        chair_supply: None,
                        verdict: Verdict::Escalate,
                        continue_rounds: None,
                        read: format!(
                            "The convergence assessment remained inconsistent after one re-ask: {reason}"
                        ),
                        unknown_fields: BTreeMap::from([(
                            MODULE_OVERRIDE_TRIGGER_FIELD.to_string(),
                            json!(ASSESSMENT_REFUSAL_AFTER_REASK),
                        )]),
                    };
                    match parse_owner_loop_assessment(
                        serde_json::to_value(fallback).ok().as_ref(),
                        &prefix,
                        &findings,
                        &finding_stamped_ids,
                        &known_sections,
                    ) {
                        Ok(context) => context.assessment,
                        Err(error) => {
                            let encoded = json!({
                                "code": "owner_loop_fallback_invalid",
                                "detail": error,
                            })
                            .to_string();
                            let _ = ports.store().record_attempt_error(
                                &attempt.attempt_id,
                                &encoded,
                                now,
                            );
                            return false;
                        }
                    }
                }
            };
            reply.convergence_assessment = serde_json::to_value(owner_assessment).ok();
        }
        let selected_sections = reply.revised_sections.clone();
        let emission_snapshot =
            match self.load_spec_merge_emission_snapshot(ports, &emission_attempt_id) {
                Ok(emissions) => emissions,
                Err(error) => {
                    let encoded = json!({
                        "code": "aggregator_emission_ledger_read_failed",
                        "detail": error.message,
                    })
                    .to_string();
                    let _ = ports
                        .store()
                        .record_attempt_error(&attempt.attempt_id, &encoded, now);
                    return false;
                }
            };
        let postcondition = check_emission_postcondition(
            &selected_sections,
            &previous_bodies,
            &emission_snapshot,
            &reply.unrevised_sections,
        );
        if postcondition.tool_call_count > postcondition.budget {
            let detail = format!(
                "emit_section tool budget exceeded: {} calls for {} selected sections (budget {}); partial fold is preserved",
                postcondition.tool_call_count,
                selected_sections.len(),
                postcondition.budget,
            );
            let encoded =
                json!({"code":"aggregator_tool_budget_exhausted","detail":detail}).to_string();
            let _ = ports
                .store()
                .record_attempt_error(&attempt.attempt_id, &encoded, now);
            return false;
        }
        if !postcondition.missing_or_unchanged.is_empty() {
            let detail = format!(
                "selected sections missing a changed emit_section body or named suppression: {}",
                postcondition.missing_or_unchanged.join(", ")
            );
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: spec aggregator {} round {}: {detail}",
                attempt.consult_id, snapshot.consult.round
            );
            let encoded = json!({
                "code": "aggregator_emission_postcondition",
                "detail": detail,
            })
            .to_string();
            let _ = ports
                .store()
                .record_attempt_error(&attempt.attempt_id, &encoded, now);
            return false;
        }
        let selected = selected_sections
            .iter()
            .map(|section| section.trim().to_ascii_lowercase())
            .collect::<BTreeSet<_>>();
        let mut emitted_sections = BTreeMap::new();
        let mut diagnostics = Vec::new();
        for emission in &emission_snapshot.emissions {
            if !selected.contains(&emission.section_name.trim().to_ascii_lowercase()) {
                diagnostics.push(format!(
                    "emit_section call {} ignored because skeleton did not select '{}'",
                    emission.tool_call_id, emission.section_name
                ));
                continue;
            }
            let canonical_name = document
                .sections
                .keys()
                .find(|name| name.eq_ignore_ascii_case(&emission.section_name))
                .cloned()
                .unwrap_or_else(|| emission.section_name.clone());
            emitted_sections.insert(canonical_name, emission.body.clone());
        }
        let decisions = match ports.store().list_spec_decisions(&campaign.campaign_id) {
            Ok(decisions) => decisions,
            Err(error) => {
                let encoded = json!({
                    "code": "aggregator_rulings_read_failed",
                    "detail": error.to_string(),
                })
                .to_string();
                let _ = ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &encoded, now);
                return false;
            }
        };
        let rulings = match campaign_normative_rulings(&campaign, &decisions) {
            Ok(rulings) => rulings,
            Err(error) => {
                let encoded = json!({
                    "code": "aggregator_rulings_invalid",
                    "detail": error.message,
                })
                .to_string();
                let _ = ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &encoded, now);
                return false;
            }
        };
        let guidance_ids = pending_owner_guidance_rulings(&rulings, snapshot.consult.round)
            .iter()
            .map(|ruling| ruling.id.clone())
            .collect::<Vec<_>>();
        if let Err(error) = reply.validate_ruling_dispositions(&guidance_ids) {
            return reject_reply("aggregator_reply_schema", error, text);
        }
        let refused = reply.ruling_supersession_refusals(&guidance_ids);
        if !refused.is_empty() {
            return reject_reply("ruling_application_refused", refused.join("; "), text);
        }
        let ruling_assessment = assess_normative_ruling_citations(&rulings, &document.sections);
        let ruling_rounds = match ports.store().list_spec_rounds(&campaign.campaign_id) {
            Ok(rounds) => rounds,
            Err(error) => {
                let encoded = json!({
                    "code": "aggregator_ruling_history_read_failed",
                    "detail": error.to_string(),
                })
                .to_string();
                let _ = ports
                    .store()
                    .record_attempt_error(&attempt.attempt_id, &encoded, now);
                return false;
            }
        };
        let ruling_tickets =
            spec_unapplied_ruling_ticketed_sections(&rulings, &document.sections, &ruling_rounds);
        let fold = document.accrete_guarded_delta_ticketed(
            &emitted_sections,
            &reply.unrevised_sections,
            &previous_bodies,
            &findings,
            previous_findings.as_deref(),
            &ruling_tickets,
        );
        let prior_over_budget_total =
            spec_prior_fold_over_budget_total(&snapshot.attempts, attempt);
        let mut report_folder = None;
        let fold_budget_park = match spec_fold_budget_action(
            spec_prior_fold_over_budget_refusals(&snapshot.attempts, attempt),
            &previous_bodies,
            &fold.document.sections,
        ) {
            SpecFoldBudgetAction::Accept => None,
            SpecFoldBudgetAction::Reask(refusal) => {
                let encoded = fold_over_budget_error_json(&refusal);
                return match ports.store().reject_llm_attempt_reply(
                    &attempt.attempt_id,
                    &encoded,
                    Some(text),
                    now,
                ) {
                    Ok(FenceOutcome::Applied(_)) => true,
                    Ok(FenceOutcome::Lost) | Err(_) => {
                        let _ =
                            ports
                                .store()
                                .record_attempt_error(&attempt.attempt_id, &encoded, now);
                        false
                    }
                };
            }
            SpecFoldBudgetAction::Park(mut refusal) => {
                refusal.recovered_bytes =
                    prior_over_budget_total.map(|prior| prior.saturating_sub(refusal.total_bytes));
                let folder = self.report_folder(ports, &snapshot.consult).await;
                match persist_spec_fold_candidate(&folder.path, &attempt.consult_id, &fold.document)
                {
                    Ok(path) => refusal.candidate_path = Some(path),
                    Err(error) => {
                        return reject("fold_candidate_write_failed", error);
                    }
                }
                report_folder = Some(folder);
                Some(refusal)
            }
        };
        document = fold.document;
        for section in &fold.suppressed {
            eprintln!(
                "{}",
                spec_fold_suppression_log_line(
                    &attempt.consult_id,
                    snapshot.consult.round,
                    section
                )
            );
        }
        for refusal in &fold.shrink_suppressed {
            eprintln!(
                "{}",
                spec_fold_shrink_suppression_log_line(
                    &attempt.consult_id,
                    snapshot.consult.round,
                    refusal,
                )
            );
        }
        let suppressed = fold.suppressed;
        let shrink_suppressed = fold.shrink_suppressed;
        let refused_revisions = suppressed
            .iter()
            .chain(shrink_suppressed.iter().map(|refusal| &refusal.section))
            .filter_map(|section| {
                let text = emitted_sections.get(section)?;
                Some((section.clone(), text.clone()))
            })
            .collect::<BTreeMap<_, _>>();
        let folded_sections = document.sections.clone();
        let mut aggregate_reply = reply;
        let aggregate_value = match serde_json::to_value(&aggregate_reply) {
            Ok(value) => value,
            Err(error) => return reject("aggregator_reply_serialize_failed", error.to_string()),
        };
        let slice_plan_outcome =
            mint_slice_plan_from_fold_output_with_execution_and_append_only_files(
                &aggregate_value,
                &attempt.attempt_id,
                0,
                document.plan_caps(),
                spec_slice_plan_execution(&campaign),
                &append_only_files,
            );
        let classified_plan = match &slice_plan_outcome {
            MintSlicePlanOutcome::Present(plan) | MintSlicePlanOutcome::Rejected { plan, .. } => {
                Some(plan)
            }
            MintSlicePlanOutcome::Reask(_) | MintSlicePlanOutcome::Park(_) => None,
        };
        use crate::spec::slice_evidence::CitationFailure;
        match crate::spec::slice_evidence::validate_fold(
            &ports.store(),
            &self.ctx.projects_consumer,
            &campaign.campaign_id,
            &document,
            classified_plan,
        )
        .await
        {
            Ok(()) => {}
            Err(CitationFailure::Unresolved(detail)) => {
                return reject_reply("spec_evidence_unresolved", detail, text);
            }
            // The reply is finished and the runner keeps it, so the attempt stays as it
            // is and the next check reads the same reply again.
            Err(CitationFailure::Unchecked(unchecked)) => {
                let retry_at =
                    self.hold_for_unchecked_citations(ports, &snapshot.consult, &unchecked);
                let held = matches!(
                    ports
                        .store()
                        .refresh_llm_attempt(&attempt.attempt_id, retry_at, now),
                    Ok(true)
                );
                return held
                    || reject(
                        prefrontal_base::routing_wait::CITATIONS_UNCHECKED,
                        unchecked.reason,
                    );
            }
        }
        let mut validation = json!({
            "schema": 1,
            "final_requested": false,
            "slice_plan": Value::Null,
            "interactions": [],
            "fence_overlap_files": [],
            "file_churn_files": [],
            "fence_spec_mismatches": [],
            "spec_path_warnings": [],
            "rejection_reasons": [],
        });
        let mut valid_plan = false;
        let mut plan_json = Value::Null;
        if let Some(plan) = classified_plan {
            // The plan names crates from the top of the campaign's checkout, where mint
            // looks for them too. The caller's folder can be in another repository.
            let existing_crates = existing_crate_directories(
                &prefrontal_base::worktree::checkout_top(&snapshot.consult.repository_root()),
            );
            let result =
                validate_slice_plan_against_spec_and_crates_with_execution_and_append_only_files(
                    plan,
                    document.plan_caps(),
                    &document.text(),
                    &existing_crates,
                    spec_slice_plan_execution(&campaign),
                    &append_only_files,
                );
            valid_plan = result.valid;
            plan_json = serde_json::to_value(plan).unwrap_or(Value::Null);
            validation = json!({
                "schema": 1,
                "final_requested": true,
                "valid": result.valid,
                "slice_plan": plan_json,
                "interactions": result.interactions,
                "fence_overlap_files": result.fence_overlap_files,
                "file_churn_files": result.file_churn_files,
                "fence_spec_mismatches": result.fence_spec_mismatches,
                "spec_path_warnings": result.spec_path_warnings,
                "rejection_reasons": result.rejection_reasons,
            });
            for warning in &result.spec_path_warnings {
                findings.push(SpecFinding {
                    id: None,
                    category: SpecFindingCategory::ScopeHonesty,
                    detail: warning.detail(),
                    blocking: false,
                    section: Some("slice_plan".to_string()),
                    evidence_need: None,
                });
                counts.increment(SpecFindingCategory::ScopeHonesty, false);
            }
            if !result.valid {
                findings.push(SpecFinding {
                    id: None,
                    category: SpecFindingCategory::ScopeHonesty,
                    detail: format!(
                        "{SPEC_MECHANICAL_SLICE_PLAN_REJECTION_PREFIX}{}",
                        result.rejection_finding()
                    ),
                    blocking: true,
                    section: Some("slice_plan".to_string()),
                    evidence_need: None,
                });
                counts.increment(SpecFindingCategory::ScopeHonesty, true);
            }
        }
        // The round's record names every seat whose provider refused the input, and the
        // model the slot moved to, so a reader sees why the panel changed. A plan above
        // replaced the whole validation object, so this comes after it.
        let refusals =
            crate::spec::panel_carry::seat_refusals(&snapshot.attempts, snapshot.consult.round);
        if !refusals.is_empty() {
            validation[crate::spec::panel_carry::SEAT_REFUSALS_KEY] = json!(refusals);
        }
        // Every spec round is decided by its convergence assessment (the owner
        // loop): the round is final only when the verdict is FOLD_AND_MINT.
        let final_requested = aggregate_reply
            .convergence_assessment
            .as_ref()
            .and_then(|raw| serde_json::from_value::<ConvergenceAssessment>(raw.clone()).ok())
            .is_some_and(|assessment| assessment.verdict == Verdict::FoldAndMint);
        validation["final_requested"] = json!(final_requested);
        let missing_required = missing_spec_draft_sections(document.sections.keys()).0;
        if final_requested && !missing_required.is_empty() {
            valid_plan = false;
            findings.push(SpecFinding {
                id: None,
                category: SpecFindingCategory::ScopeHonesty,
                detail: format!(
                    "{SPEC_MECHANICAL_MISSING_SECTIONS_PREFIX}{}",
                    missing_required.join(", ")
                ),
                blocking: true,
                section: Some("spec_document".to_string()),
                evidence_need: None,
            });
            counts.increment(SpecFindingCategory::ScopeHonesty, true);
        }
        // The machine plan drives minting, so a prose inventory that clearly names
        // more slices is a blocking divergence rather than harmless narration.
        if final_requested && valid_plan {
            if let Some(plan) = classified_plan {
                if let Some(finding) = prose_slice_plan_divergence_finding(
                    document.sections.get("slice_plan").map(String::as_str),
                    plan.slices.len(),
                ) {
                    valid_plan = false;
                    counts.increment(finding.category, finding.blocking);
                    findings.push(finding);
                }
            }
        }
        validation["valid"] = json!(valid_plan);
        validation["fold_conflict_suppressed"] = json!(suppressed);
        validation["shrink_suppressed"] = json!(shrink_suppressed);
        validation["aggregator_body_diagnostics"] = json!(diagnostics);
        let known_sections: Vec<String> = document
            .sections
            .keys()
            .map(|name| name.trim().to_ascii_lowercase())
            .collect();
        let unrevised = spec_indicted_unrevised_sections(
            &findings,
            &ruling_tickets,
            &aggregate_reply,
            &known_sections,
        );
        validation["indicted_unrevised"] = json!(unrevised.into_iter().collect::<Vec<_>>());
        validation["suspect_ruling_citations"] = json!(ruling_assessment.suspect);
        let owner_guidance =
            owner_guidance_dispositions(&rulings, snapshot.consult.round, &aggregate_reply);
        if !owner_guidance.is_empty() {
            validation[OWNER_GUIDANCE_VALIDATION_KEY] = json!(owner_guidance);
        }

        let (owner_loop_context, owner_loop_action) = {
            let prefix = match self.spec_owner_loop_trajectory_prefix(
                ports,
                &campaign.campaign_id,
                snapshot.consult.round,
            ) {
                Ok(prefix) => prefix,
                Err(error) => return reject("owner_loop_trajectory_read_failed", error.message),
            };
            let mut forced_trigger = None;
            let mut context = match parse_owner_loop_assessment(
                aggregate_reply.convergence_assessment.as_ref(),
                &prefix,
                &findings,
                &finding_stamped_ids,
                &known_sections,
            ) {
                Ok(context) => context,
                Err(reason) if attempt.attempt_n == 1 => {
                    if let Err(error) = self.record_owner_loop_reask_after_invalid_assessment(
                        ports,
                        &campaign.campaign_id,
                        snapshot.consult.round,
                        prefix,
                        &findings,
                        &known_sections,
                        aggregate_reply.convergence_assessment.as_ref(),
                        &reason,
                        now,
                    ) {
                        return reject("owner_loop_decision_write_failed", error.message);
                    }
                    return reject_reply("aggregator_assessment_reask", reason, text);
                }
                Err(reason) => {
                    // The fallback re-enters the same validation, so its trajectory
                    // must be the canonical history (prefix plus current count):
                    // the ledger is the authority, and any other claim would be
                    // re-asked as a divergence.
                    let current_count = cluster_blocking_findings(
                        &findings,
                        known_sections.iter().map(String::as_str),
                    )
                    .len() as u32;
                    let mut trajectory = prefix.clone();
                    trajectory.push(current_count);
                    let fallback = ConvergenceAssessment {
                        trajectory,
                        novelty_rate: 0.0,
                        chair_supply: None,
                        verdict: Verdict::Escalate,
                        continue_rounds: None,
                        read: format!(
                            "The convergence assessment remained inconsistent after one re-ask: {reason}"
                        ),
                        unknown_fields: BTreeMap::new(),
                    };
                    let raw = serde_json::to_value(&fallback).unwrap_or(Value::Null);
                    match parse_owner_loop_assessment(
                        Some(&raw),
                        &prefix,
                        &findings,
                        &finding_stamped_ids,
                        &known_sections,
                    ) {
                        Ok(context) => {
                            forced_trigger = Some(ASSESSMENT_REFUSAL_AFTER_REASK.to_string());
                            context
                        }
                        Err(error) => return reject("owner_loop_fallback_invalid", error),
                    }
                }
            };
            context.refused_revisions = refused_revisions;
            if forced_trigger.is_none() {
                forced_trigger = context
                    .assessment
                    .unknown_fields
                    .remove(MODULE_OVERRIDE_TRIGGER_FIELD)
                    .and_then(|value| value.as_str().map(str::to_string));
            }
            if document.mint == SpecMintPolicy::Owner
                && context.assessment.verdict == Verdict::FoldAndMint
            {
                context.assessment.continue_rounds = Some(1);
            }
            aggregate_reply.convergence_assessment = serde_json::to_value(&context.assessment).ok();
            let grant = match self.latest_owner_continue_grant(ports, &campaign.campaign_id) {
                Ok(grant) => grant,
                Err(error) => return reject("owner_loop_decision_read_failed", error.message),
            };
            let action = owner_loop_boundary_action(
                &context,
                snapshot.consult.round,
                grant.as_ref(),
                forced_trigger.as_deref(),
                Some(SpecRoundCap {
                    rounds_used: campaign.spec_rounds_used,
                    cap: campaign.spec_round_cap,
                }),
            );
            // A campaign whose every gather attempt failed was reviewed on its
            // frozen includes alone; its fold may mint only on the owner's word.
            let action = hold_fold_without_gather(action, snapshot.consult.gatherer_failed);
            let action = hold_fold_for_owner(action, document.mint);
            if document.mint == SpecMintPolicy::Owner
                && fold_budget_park.is_none()
                && matches!(action, OwnerLoopBoundaryAction::Escalate { .. })
            {
                if let Some(plan) = classified_plan {
                    let repo_root = prefrontal_base::worktree::checkout_top(
                        &snapshot.consult.repository_root(),
                    );
                    let integration_commit = match resolve_mint_integration_commit(
                        &repo_root,
                        campaign.integration_ref.as_deref(),
                    )
                    .await
                    {
                        Ok(commit) => commit,
                        Err(error) => return reject(error.code, error.message),
                    };
                    match check_owner_candidate_fence_citations(
                        plan,
                        &document,
                        repo_root,
                        integration_commit,
                    )
                    .await
                    {
                        Ok(Some(rejection)) => {
                            return reject_reply(&rejection.class_tokens(), rejection.detail, text);
                        }
                        Ok(None) => {}
                        Err(error) => return reject(error.code, error.message),
                    }
                }
            }
            if let Err(error) = self.record_owner_loop_assessment_and_verdict(
                ports,
                &campaign.campaign_id,
                snapshot.consult.round,
                &context.assessment,
                now,
            ) {
                return reject("owner_loop_decision_write_failed", error.message);
            }
            if let OwnerLoopBoundaryAction::Escalate {
                trigger: Some(trigger),
                ..
            } = &action
            {
                if let Err(error) = self.record_owner_loop_override(
                    ports,
                    &campaign.campaign_id,
                    snapshot.consult.round,
                    &context,
                    trigger,
                    now,
                ) {
                    return reject("owner_loop_decision_write_failed", error.message);
                }
            }
            (context, action)
        };
        // Synthesize owns the bounded slice_plan_absent re-ask and park policy. A final
        // aggregate with a complete document must reach that policy instead of becoming
        // another panel finding merely because the durable aggregate has no machine plan.
        let recoverable_absent_plan = final_requested
            && missing_required.is_empty()
            && matches!(
                slice_plan_outcome,
                MintSlicePlanOutcome::Reask(_) | MintSlicePlanOutcome::Park(_)
            );
        let next_phase = match (fold_budget_park.as_ref(), &owner_loop_action) {
            (Some(_), _) => CampaignPhase::Fanout,
            (None, OwnerLoopBoundaryAction::FoldAndMint)
                if valid_plan || recoverable_absent_plan =>
            {
                CampaignPhase::Synthesize
            }
            (None, OwnerLoopBoundaryAction::FoldAndMint) => CampaignPhase::Fanout,
            (
                None,
                OwnerLoopBoundaryAction::Continue | OwnerLoopBoundaryAction::Escalate { .. },
            ) => CampaignPhase::Fanout,
        };
        let next_panel = if next_phase == CampaignPhase::Fanout {
            let current: Vec<Option<PanelMember>> = snapshot
                .panel_round
                .as_ref()
                .and_then(|panel| serde_json::from_str(&panel.panel_json).ok())
                .unwrap_or_default();
            // A seat without a verdict this round is dropped for this round only and
            // seated again next round; two consecutive misses, or the owner choosing to
            // continue without it, retire it for the campaign (see panel_carry).
            let previous_panel: Option<Vec<Option<PanelMember>>> = match ports
                .store()
                .list_panel_rounds(&snapshot.consult.consult_id)
            {
                Ok(rounds) => rounds
                    .iter()
                    .find(|panel| panel.round == snapshot.consult.round - 1)
                    .and_then(|panel| serde_json::from_str(&panel.panel_json).ok()),
                Err(error) => {
                    return reject("aggregator_panel_rounds_read_failed", error.to_string())
                }
            };
            let owner_dropped = crate::spec::panel_carry::owner_dropped_slots(
                &snapshot.attempts,
                snapshot.consult.round,
                |ask_id| AskStore::get(ports.store().as_ref(), ask_id).ok().flatten(),
            );
            let carried = crate::spec::panel_carry::carry_spec_panel(
                &current,
                snapshot.consult.round,
                previous_panel.as_deref(),
                &snapshot.attempts,
                &snapshot.member_verdicts,
                &owner_dropped,
            );
            if !carried.retirements.is_empty() {
                validation[crate::spec::panel_carry::SEAT_RETIREMENTS_KEY] =
                    json!(carried.retirements);
            }
            let survivors = carried.panel;
            if !survivors.iter().any(Option::is_some) {
                None
            } else {
                let Some(current_panel) = snapshot.panel_round.as_ref() else {
                    return reject(
                        "aggregator_panel_round_missing",
                        "no panel_round row for the current round".into(),
                    );
                };
                let Ok(panel_json) = serde_json::to_string(&survivors) else {
                    return reject("aggregator_panel_serialize_failed", "survivors".into());
                };
                let mut next = PanelRoundInput {
                    consult_id: attempt.consult_id.clone(),
                    round: snapshot.consult.round + 1,
                    panel_json,
                    runner_up_json: current_panel.runner_up_json.clone(),
                    admission_snapshot_ref: current_panel.admission_snapshot_ref.clone(),
                    shortfall_json: current_panel.shortfall_json.clone(),
                    selection_meta_json: current_panel.selection_meta_json.clone(),
                };
                if let Err(error) =
                    crate::consult::panel_record::keep_in_round(&mut next, &snapshot.attempts)
                {
                    return reject("aggregator_panel_serialize_failed", error.to_string());
                }
                Some(next)
            }
        } else {
            None
        };
        if next_phase == CampaignPhase::Fanout && next_panel.is_none() {
            return reject(
                "aggregator_no_surviving_panel",
                "next round needs a panel but no seat survived this round".into(),
            );
        }
        let evidence_watermark = snapshot
            .panel_round
            .as_ref()
            .map(|panel| panel.evidence_watermark);
        if let Some(drift) = evidence_drift_context_with(&snapshot.consult, || {
            let records = ports
                .store()
                .list_consult_evidence(&snapshot.consult.consult_id, evidence_watermark)
                .ok()?;
            Some(
                records
                    .iter()
                    .filter_map(|record| evidence_record_to_unit(record).ok())
                    .collect::<Vec<_>>(),
            )
        }) {
            validation["evidence_drift"] = json!(drift.line);
        }
        if let Some(refusal) = fold_budget_park.as_ref() {
            let folder = report_folder
                .as_ref()
                .expect("fold candidate has a report folder");
            let report_path = match Self::owner_loop_decision_report_path(
                ports,
                &folder.path,
                &snapshot.consult,
                &campaign,
                snapshot.consult.round,
            ) {
                Ok(path) => path,
                Err(error) => return reject("owner_loop_report_write_failed", error.message),
            };
            let current_revised_sections = aggregate_reply
                .revised_sections
                .iter()
                .map(|section| section.trim().to_ascii_lowercase())
                .collect::<BTreeSet<_>>();
            if let Err(error) = self.write_owner_loop_round_report(
                ports,
                &snapshot,
                &report_path,
                snapshot.consult.round,
                Some(&owner_loop_context),
                &findings,
                &campaign,
                &document,
                &current_revised_sections,
                &owner_guidance,
                aggregate_reply.slice_plan.as_ref(),
                Some(refusal),
                None,
            ) {
                return reject("owner_loop_report_write_failed", error.message);
            }
            if let Err(error) = self.create_fold_over_budget_ask(
                ports,
                &snapshot,
                snapshot.consult.round,
                refusal,
                &report_path,
                now,
            ) {
                return reject("owner_loop_ask_write_failed", error.message);
            }
        } else if let OwnerLoopBoundaryAction::Escalate {
            trigger,
            unexpired_grant_through,
        } = &owner_loop_action
        {
            let folder = self.report_folder(ports, &snapshot.consult).await;
            let context = &owner_loop_context;
            let current_revised_sections = aggregate_reply
                .revised_sections
                .iter()
                .map(|section| section.trim().to_ascii_lowercase())
                .collect::<BTreeSet<_>>();
            if let Err(error) = self.create_owner_loop_escalation_ask(
                ports,
                &snapshot,
                &folder.path,
                snapshot.consult.round,
                context,
                &findings,
                &campaign,
                &document,
                &current_revised_sections,
                &owner_guidance,
                aggregate_reply.slice_plan.as_ref(),
                trigger.as_deref(),
                *unexpired_grant_through,
                now,
            ) {
                return reject("owner_loop_ask_write_failed", error.message);
            }
            report_folder = Some(folder);
        }
        let Ok(aggregator_json) = serde_json::to_string(&aggregate_reply) else {
            return reject("aggregator_reply_serialize_failed", "reply".into());
        };
        let record_result = ports.store().record_spec_round(&RecordSpecRoundInput {
            campaign_id: attempt.consult_id.clone(),
            expected_generation: campaign.lease_generation,
            expected_phase_epoch: snapshot.consult.phase_epoch,
            round: snapshot.consult.round,
            finding_counts_json: serde_json::to_string(&counts)
                .unwrap_or_else(|_| "{}".to_string()),
            findings_json: serde_json::to_string(&findings).unwrap_or_else(|_| "[]".to_string()),
            accepted_sections_json: serde_json::to_string(&folded_sections)
                .unwrap_or_else(|_| "{}".to_string()),
            validation_json: validation.to_string(),
            aggregator_json,
            aggregator_attempt_id: attempt.attempt_id.clone(),
            document_json: serde_json::to_string(&document)
                .unwrap_or_else(|_| campaign.spec_document_json.clone()),
            next_phase,
            next_panel,
            // The owner loop, not the round cap, ends a spec campaign.
            ignore_round_cap: true,
            owner_loop_escalated: fold_budget_park.is_some()
                || matches!(owner_loop_action, OwnerLoopBoundaryAction::Escalate { .. }),
            failure_reason: None,
            now,
        });
        let _ = plan_json;
        match record_result {
            Ok(MutationOutcome::Applied | MutationOutcome::ExistingIdentical) => {
                let folder = match report_folder {
                    Some(folder) => folder,
                    None => self.report_folder(ports, &snapshot.consult).await,
                };
                let directory = folder
                    .path
                    .join(format!("consult-{}", snapshot.consult.consult_id));
                if let Err(error) = publish_spec_round_fold(
                    &directory,
                    &snapshot.consult.consult_id,
                    snapshot.consult.round,
                    &document,
                ) {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: could not write the merged spec for campaign {}, round {} to the task-outputs folder; the merge is stored, and work show writes the file again when it lists the campaign: {error}",
                        snapshot.consult.consult_id, snapshot.consult.round,
                    );
                }
                if matches!(owner_loop_action, OwnerLoopBoundaryAction::Escalate { .. }) {
                    self.record_owner_loop_escalation_wake(
                        ports,
                        &snapshot,
                        snapshot.consult.round,
                    );
                }
                true
            }
            Ok(other) => reject(
                "aggregator_round_fence_refused",
                format!(
                    "record_spec_round refused ({other:?}) at generation {} epoch {} round {}",
                    campaign.lease_generation, snapshot.consult.phase_epoch, snapshot.consult.round
                ),
            ),
            Err(error) => reject(
                "aggregator_round_write_failed",
                format!("record_spec_round: {error}"),
            ),
        }
    }

    /// Harvest the targeted gather a spec campaign runs between rounds: stage its
    /// snippets like any consult gather, match its answers to the questions it was
    /// asked, and promote the units together with the outcome row, so the answered
    /// findings leave the carried ledger in the same write that makes their evidence
    /// visible to the next round.
    pub fn harvest_spec_evidence_regather(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        text: &str,
        now: i64,
    ) -> bool {
        let record_error = |code: &str, message: String| {
            // The message of an undecodable reply quotes the reply; it is on the attempt's row.
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: spec targeted gather {} refused: {code} reply_bytes={}",
                attempt.attempt_id,
                text.len()
            );
            let error_json =
                json!({"code": code, "class": "permanent", "message": message}).to_string();
            let _ = ports
                .store()
                .record_attempt_error(&attempt.attempt_id, &error_json, now);
            false
        };
        let (mut output, dropped) = match parse_gather_final_output_with_repairs(text) {
            Ok(decoded) => decoded,
            Err(error) => return record_error("gather_output_invalid", error.to_string()),
        };
        let context = match consult_gather_registry_context(attempt) {
            Ok(context) => context,
            Err(error) => {
                return record_error("gather_registry_context_invalid", error.to_string())
            }
        };
        let Some((source_round, questions)) =
            crate::spec::regather::spec_regather_attempt_questions(attempt)
        else {
            return record_error(
                "gather_registry_context_invalid",
                "the targeted gather carries no questions".to_string(),
            );
        };
        let (answered, unanswered) = crate::spec::regather::spec_regather_outcome(
            &questions,
            output.answers.iter().map(|answer| {
                (
                    answer.question_id.clone(),
                    answer.statement.clone(),
                    answer.citations.clone(),
                )
            }),
            output
                .unanswered
                .iter()
                .map(|open| (open.question_id.clone(), open.reason.as_str().to_string())),
        );
        let request = crate::spec::regather::spec_regather_prompt(&questions);
        let git_head = context.git_head.clone().unwrap_or_default();
        let mut index = 0usize;
        let mut deferred_omissions = Vec::new();
        let snippet_sources = crate::spec::regather::merge_regather_snippets(
            &mut output.snippets,
            |path, start, end| {
                crate::gather_evidence::runtime::can_coalesce_gather_range(
                    &context, path, start, end,
                )
            },
        );
        ingest_merged_gather_final_output_with(
            &git_head,
            &request,
            &[],
            output,
            |draft| {
                let tool_call_key = format!("regather-final-json-{index}");
                index += 1;
                self.stage_consult_evidence_draft(
                    ports,
                    &attempt.attempt_id,
                    &tool_call_key,
                    &context,
                    draft,
                    now,
                )
                .map(|_| ())
            },
            &mut deferred_omissions,
        );
        match ports.store().settle_spec_evidence_regather(
            &attempt.attempt_id,
            source_round,
            &questions,
            &answered,
            &unanswered,
            &snippet_sources,
            now,
        ) {
            Ok(prefrontal_core_store::SpecEvidenceRegatherSettle::Recorded(_))
            | Ok(prefrontal_core_store::SpecEvidenceRegatherSettle::AlreadyRecorded) => {
                self.record_gather_reply_repairs(ports, attempt, &dropped, now);
                true
            }
            Ok(prefrontal_core_store::SpecEvidenceRegatherSettle::Fenced)
            | Ok(prefrontal_core_store::SpecEvidenceRegatherSettle::Ambiguous) => false,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: spec targeted gather harvest failed for {}: {error}",
                    attempt.attempt_id
                );
                false
            }
        }
    }
}
