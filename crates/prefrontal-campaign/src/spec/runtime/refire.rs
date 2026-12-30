//! Spec refire.

use super::owner_loop::owner_available_ms;
use super::refire_ledger::SpecRefireLedger;
use super::refire_ruling_ids::*;
use super::*;
use crate::campaign::default_branch::is_unnamed_integration_ref;
use crate::consult::runtime::StagedConsultOutput;
use prefrontal_core::work_graph::types::SliceWorkerDemand;
use prefrontal_core_store::SpecRefireSuccessor;

#[cfg(test)]
#[path = "refire_lineage_tests.rs"]
mod lineage_tests;

impl CampaignService {
    /// Promotion lets an accepted predecessor park answer finish before replacing
    /// its fold. Other answers conflict because they can release the source's
    /// phase. Persist the park retry budget so a restart cannot renew the wait.
    pub async fn defer_spec_refire_owner_answer(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        error: &ManagerOpError,
        now: i64,
    ) -> Result<bool, ManagerOpError> {
        let Some(source_id) = refired_from_from_prompt(&snapshot.consult.prompt_json) else {
            return Ok(false);
        };
        if snapshot.consult.phase != LifecyclePhase::Classify || error.code != "store_error"
            || !error.message.ends_with(&format!(
                "Campaign {source_id} has an owner answer or mint awaiting completion; refire is refused until it finishes."
            ))
        {
            return Ok(false);
        }
        let consult_id = &snapshot.consult.consult_id;
        let source = ports
            .store()
            .get_campaign(&source_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("spec refire predecessor disappeared"))?;
        let round = source.round_cursor.saturating_sub(1).max(0);
        let mut conflicting_answer = None;
        for ask_id in [
            format!("owner-loop-{source_id}-r{round}"),
            format!("owner-loop-{source_id}-mint-r{round}"),
        ] {
            let pending = AskStore::get(ports.store().as_ref(), &ask_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .filter(|ask| {
                    ask.answer.is_some()
                        && ask.consumed_at.is_none()
                        && ask.canceled_at.is_none()
                        && ask.auto_proceeded_at.is_none()
                });
            if let Some(ask) = pending.filter(|ask| !spec_owner_answer_is_park(ask)) {
                conflicting_answer = Some(format!(
                    "{ask_id}: {}",
                    ask.answer.as_deref().unwrap_or_default()
                ));
                break;
            }
        }
        if ports
            .store()
            .spec_owner_mint_pending(&source_id)
            .map_err(ManagerOpError::store)?
        {
            conflicting_answer = Some(
                ports
                    .store()
                    .latest_spec_decision(&source_id, SpecDecisionKind::OwnerAnswer)
                    .map_err(ManagerOpError::store)?
                    .map_or_else(
                        || "fold or mint awaiting completion".to_string(),
                        |decision| decision.payload_text,
                    ),
            );
        }
        self.consult.clear_drive_failure(consult_id);
        if let Some(answer) = conflicting_answer {
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                &format!("spec_refire_owner_answer_conflict: campaign {source_id} still has your answer {answer:?} waiting to run, and it would resume or mint that campaign, so refire {consult_id} can't replace it. Nothing was reviewed. Let that answer run, or answer park instead, then refire."),
                None,
            ).await?;
            return Ok(true);
        }
        let reason = format!("spec_refire_owner_answer_pending: predecessor {source_id} has an owner answer or mint awaiting completion");
        let prior = ports
            .store()
            .consult_routing_wait(consult_id)
            .map_err(ManagerOpError::store)?
            .and_then(|raw| prefrontal_base::routing_wait::RoutingWait::from_error_json(Some(&raw)))
            .filter(|wait| wait.reason == reason);
        let deadline = prior.map_or(now.saturating_add(10 * 60_000), |wait| wait.deadline);
        if now >= deadline {
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                &format!("spec_refire_owner_answer_wait_exhausted: predecessor {source_id}'s pending owner answer or mint did not finish within 10 minutes"),
                None,
            ).await?;
        } else {
            let wait = prefrontal_base::routing_wait::RoutingWait {
                reason,
                retry_at: now.saturating_add(3_000).min(deadline),
                deadline,
                refused_probes: 0,
                provider_gave_no_reset: false,
                reading_resets_at_ms: None,
                provider_resets_at_ms: None,
                pinned_route: None,
                review_hold: None,
            };
            ports
                .store()
                .defer_consult_routing(consult_id, Some(&wait.error_json()), Some(wait.retry_at))
                .map_err(ManagerOpError::store)?;
            ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
        }
        Ok(true)
    }

    /// Refire a recovery ask only after the prompt route has checked its recipient
    /// and notice receipt. Launch failures leave the ask unanswered for a retry.
    pub async fn refire_spec_parked_answer(
        &self,
        ports: Arc<dyn CampaignPorts>,
        request: Value,
    ) -> Result<Value, ManagerOpError> {
        let ask_id = request["askId"]
            .as_str()
            .ok_or_else(|| ManagerOpError::invalid("missing askId"))?;
        let ask = AskStore::get(ports.store().as_ref(), ask_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("recovery ask is missing"))?;
        let answer = request["answer"]
            .as_str()
            .ok_or_else(|| ManagerOpError::invalid("missing answer"))?;
        let caller = request["callerSession"].as_str().unwrap_or_default();
        let wire = ports
            .store()
            .ask_wire_projection(&ask)
            .map_err(ManagerOpError::store)?;
        // The store omits revision one from unchanged asks. Compare its default
        // exactly as the prompt route does; an absent request revision is invalid.
        if ask.parent_session_id.as_deref() != Some(caller)
            || ask.canceled_at.is_some()
            || ask.answer.is_some()
            || request["revision"].as_i64() != Some(wire["revision"].as_i64().unwrap_or(1))
        {
            return Err(ManagerOpError::invalid("Recovery ask changed or is not answerable by this caller; answer was not accepted."));
        }
        let Some(SpecRecoveryAnswer::Refire {
            rulings,
            mode,
            roster,
        }) = spec_recovery_answer(&ask, answer)
        else {
            return Err(ManagerOpError::invalid(
                "This recovery answer doesn't choose a refire, so no successor campaign was started.",
            ));
        };
        let source = ports
            .store()
            .get_consult(&ask.asker_session_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("recovery source consult is missing"))?;
        let mut params: AthenaConsultParams = serde_json::from_value(json!({
            "prompt": "", "requestedKind": "spec", "refire": source.consult_id, "mode": mode,
            "callerKind": source.caller_kind, "callerSession": caller,
            "callerProviderId": source.caller_provider_id, "callerDirectory": source.caller_directory,
            "availableModels": serde_json::from_str::<Value>(&source.available_models_json).unwrap_or(json!([])),
            "excludeRouteKeys": serde_json::from_str::<Value>(&source.exclude_route_keys_json).unwrap_or(json!([])),
            "subscriptionKeys": serde_json::from_str::<Value>(&source.subscription_keys_json).unwrap_or(json!([])),
        })).map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        params.inline_refire_rulings = (!rulings.is_empty()).then(|| rulings.to_string());
        if let Some(roster) = roster {
            self.require_current_refire_wall(ports.as_ref(), &source.consult_id, ask_id)?;
            let snapshot = ports
                .store()
                .get_consult_snapshot(&source.consult_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError::corrupt("recovery source consult is missing"))?;
            params.refire_panel_exclusions = self
                .preflight_wall_roster(ports.as_ref(), &snapshot, &roster)
                .await?;
            params.refire_wall_ask = Some(ask_id.to_string());
        }
        let mut receipt =
            heap_future(|| self.spec_runtime_spec_refire_command_seam(ports.clone(), params))
                .await?;
        receipt["kind"] = json!("spec");
        Ok(json!({"handled": true, "specStart": receipt}))
    }

    /// Assemble a terminal or owner-parked campaign's stored round fold into
    /// a fresh draft, then hand it back to the ordinary Athena spec fire path.
    pub async fn spec_runtime_spec_refire_command_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        mut params: AthenaConsultParams,
    ) -> Result<Value, ManagerOpError> {
        ManagerOpError::require_current_computer(ports.store())?;
        let source_id = params
            .refire
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| ManagerOpError::invalid("spec refire requires a source campaign id"))?
            .to_string();
        if !source_id.starts_with("ct_") {
            return Err(ManagerOpError::invalid(
                "spec refire source campaign id must start with ct_",
            ));
        }
        // File controls must be applied before mode-dependent eligibility and
        // owner-authority checks, just like controls parsed from an inline prompt.
        if params.prompt_file.is_some() && !params.prompt.trim().is_empty() {
            return Err(ManagerOpError::spec_refire_rulings_invalid(
                "work spec prompt_file is exclusive with prompt; pass one rulings source",
            ));
        }
        let folders =
            if params.prompt_file.is_some() || params.rulings.is_some() || params.draft.is_some() {
                self.spec_project_folders(&params.caller_directory).await
            } else {
                Vec::new()
            };
        let prompt_file_front_matter = params
            .prompt_file
            .as_deref()
            .map(|path| read_spec_ruling_prompt_file(&params.caller_directory, &folders, path))
            .transpose()?;
        let inline_front_matter = params
            .inline_refire_rulings
            .as_deref()
            .map(|text| parse_spec_ruling_file_parts(text, "work prompt"))
            .transpose()?;
        let rulings_file_front_matter = params
            .rulings
            .as_deref()
            .map(|path| {
                read_spec_ruling_file_under_project(&params.caller_directory, &folders, path)
            })
            .transpose()?;
        let requested_front_matter = rulings_file_front_matter
            .clone()
            .or(prompt_file_front_matter.clone())
            .or(inline_front_matter.clone());
        if let Some(parts) = requested_front_matter.as_ref() {
            if let Some(reference) = parts.integration_ref.as_ref() {
                params.integration_ref = Some(reference.clone());
            }
            match parts.rounds {
                Some(0) => {
                    params.mode = SpecRefireMode::MintOnly;
                    params.rounds_cap = None;
                }
                Some(rounds) => params.rounds_cap = Some(rounds),
                None => {}
            }
        }
        let wall_refire = if let Some(ask) = params.refire_wall_ask.as_deref() {
            self.require_current_refire_wall(ports.as_ref(), &source_id, ask)?;
            if params.mode != SpecRefireMode::Full {
                return Err(ManagerOpError::invalid("A wall answer refires the whole campaign with the new roster, so rounds: 0 (mint only) does not apply. Send the answer again without rounds: 0."));
            }
            true
        } else {
            false
        };
        // Validate every refire wire field except the intentionally absent prompt before
        // consulting source state. The assembled fold becomes the real prompt below.
        let mut request_validation = params.clone();
        request_validation.prompt = "spec refire source validation".to_string();
        self.validate_athena_request_params(&request_validation, "athena.consult")?;
        if params.rounds_cap.is_some_and(|rounds| rounds < 1) {
            return Err(ManagerOpError::invalid(
                "athena.consult roundsCap must be at least one",
            ));
        }
        let source = ports
            .store()
            .get_campaign(&source_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::spec_refire_source_not_found(&source_id))?;
        if source.spec_refire_block_reason.is_none()
            && spec_owner_mint_wait(ports.store().as_ref(), &source_id)
                .map_err(ManagerOpError::store)?
                .is_some_and(|wait| wait.phase == "minting")
        {
            return Err(ManagerOpError {
                code: "spec_owner_mint_pending",
                message: format!("Campaign {source_id} is minting the fold its owner accepted; refire is refused while that mint is pending. Wait for the slices or a mint failure. No new review round was started."),
            });
        }
        if let Some(successor_id) = ports
            .store()
            .live_spec_refire_successor(&source_id)
            .map_err(ManagerOpError::store)?
        {
            return Err(ManagerOpError::spec_refire_live_successor_exists(
                &source_id,
                &successor_id,
            ));
        }
        // Cancellation persists as Failed with terminal outcome `canceled`. If no
        // panel round started, the owner may refire either it or its predecessor;
        // the predecessor stays closed rather than resuming old work or reminders.
        // Older campaigns sometimes paused for an owner answer while leaving model
        // attempts active. Settle those attempts only if the stored owner ask proves
        // the campaign is paused, so the busy-source check below is not a false refusal.
        if !wall_refire {
            ports
                .store()
                .settle_spec_parked_attempts(&source_id, now_ms())
                .map_err(ManagerOpError::store)?;
        }
        let source_snapshot = ports
            .store()
            .get_consult_snapshot(&source_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("spec refire source consult is missing"))?;
        // The answer tool acknowledges before the recovery driver records the
        // owner decision and its rulings. Refire must cross that same durable
        // boundary before checking mint-only authority or projecting the ledger.
        let source = if source.holding_reason == Some(SpecHoldingReason::EscalationParked)
            && AskStore::get(
                ports.store().as_ref(),
                &spec_owner_loop_ask_id(
                    &source_snapshot,
                    source_snapshot.consult.round.saturating_sub(1).max(0),
                ),
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some_and(|ask| {
                ask.answer.is_some() && ask.consumed_at.is_none() && ask.canceled_at.is_none()
            }) {
            self.spec_drive_owner_loop_parked_seam(ports.as_ref(), &source_snapshot)
                .await?;
            ports
                .store()
                .get_campaign(&source_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError::corrupt("spec refire source campaign is missing"))?
        } else {
            source
        };
        if let Some(reason) = source.spec_refire_block_reason.as_deref() {
            return Err(ManagerOpError::invalid(format!(
                "spec refire source {source_id} is unrefireable after an owner accepted its over-ceiling fold: {reason}"
            )));
        }
        let source_has_pending_attempts = source_snapshot.attempts.iter().any(|attempt| {
            matches!(
                attempt.state,
                LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling
            )
        });
        let owner_parked = ports
            .store()
            .spec_resume_reminder_source_is_parked(&source_id)
            .map_err(ManagerOpError::store)?;
        if source_has_pending_attempts && !wall_refire {
            return Err(prefrontal_base::spec_attempts::spec_refire_source_busy(
                &source_id,
                &source_snapshot.attempts,
            ));
        }
        let superseding_successor = ports
            .store()
            .spec_refire_superseding_successor(&source_id)
            .map_err(ManagerOpError::store)?;
        if let Some(successor_id) = superseding_successor {
            return Err(ManagerOpError::spec_refire_source_not_terminal(
                &source_id,
                "superseded",
                Some(&format!("superseded by {successor_id}")),
            ));
        }
        // A mint parked on a citation refusal holds at MINT with its park ask; the
        // refire is the owner's answer to that ask, in either mode.
        let detail_parked = source.phase == CampaignPhase::Mint
            && AskStore::get(
                ports.store().as_ref(),
                &spec_missing_detail_ask_id(&source_id),
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some_and(|ask| ask.canceled_at.is_none());
        if detail_parked
            && params.mode == SpecRefireMode::MintOnly
            && !self
                .spec_mint_missing_details(ports.as_ref(), &source_snapshot)?
                .blocking
                .is_empty()
        {
            return Err(ManagerOpError::invalid(
                format!("missing finding detail requires a rounds refire; mint-only cannot repair the review. Call work(action=\"spec\", id=\"{source_id}\", prompt=\"---\\nrounds: 1\\n---\\n<chair rulings>\")"),
            ));
        }
        let source_is_eligible = wall_refire
            || source.phase == CampaignPhase::Superseded
            || spec_refire_source_is_eligible(
                source.phase,
                owner_parked,
                params.mode,
                source_has_pending_attempts,
            );
        if !source_is_eligible {
            let mut error = ManagerOpError::spec_refire_source_not_terminal(
                &source_id,
                source.presented_phase_token(),
                source.terminal_outcome.as_deref(),
            );
            error.message.push_str(&format!(
                " Source state: phase={}, holding_reason={}. Wait for an owner recovery ask or cancel the source before refiring it with the same rulings.",
                source.phase.token(), source.holding_reason.map(|holding| holding.token()).unwrap_or("none"),
            ));
            return Err(error);
        }
        // A failed campaign cannot ask its owner for another decision. An explicit
        // mint-only refire authorizes planning from its stored spec document plus
        // chair rulings. Check for an empty document first so the refusal names a
        // fresh-draft remedy, not an owner answer the failed campaign cannot record.
        let mut document = spec_refire_source_document(&source)?;
        let stored_document = document.clone();
        let (edited_sections, edited_demand) = params
            .draft
            .as_deref()
            .map(|path| {
                spec_refire_edited_sections(&params.caller_directory, &folders, path, &document)
            })
            .transpose()?
            .unzip();
        if let Some(sections) = &edited_sections {
            document.sections.extend(sections.clone());
        }
        if params.mode == SpecRefireMode::MintOnly
            && !self.spec_mint_only_source_authorized(ports.as_ref(), &source_id)?
        {
            return Err(ManagerOpError::mint_only_requires_owner_decision(
                &source_id,
            ));
        }
        if params.mode == SpecRefireMode::MintOnly {
            // Check the stored provider/model used for ruling application and slice
            // planning before importing rulings, writing a draft or starting a consult.
            // A lineage with no stored route is not refused: the refire's first leg
            // selects one the way a first fire does.
            self.spec_mint_only_source_route(ports.as_ref(), &source_id)?;
        }
        // Which integration ref the successor carries. An explicit one supplied
        // with the refire wins over the predecessor row's, because the owner who
        // supplies it is answering the refusal that says the row has no usable
        // ref; otherwise the predecessor's ref is carried so a shared-serialized
        // lineage stays mintable. Either way the assembled draft is re-validated
        // against the campaign's root at the fire below - the recorded branch
        // may have been deleted since the predecessor fired.
        let requested_integration_ref = params
            .integration_ref
            .as_deref()
            .map(str::trim)
            .filter(|reference| !reference.is_empty())
            .map(str::to_string);
        if params.integration_ref.is_some() && requested_integration_ref.is_none() {
            return Err(ManagerOpError::invalid(
                "athena.consult integrationRef must name a git ref",
            ));
        }
        let explicit_integration_ref = requested_integration_ref.clone();
        let carried_integration_ref =
            requested_integration_ref.or_else(|| source.integration_ref.clone());
        let requested_evidence = requested_front_matter
            .as_ref()
            .and_then(|parts| parts.evidence.clone());
        let requested_withdrawals = requested_front_matter
            .as_ref()
            .map(|parts| parts.withdraw.clone())
            .unwrap_or_default();
        // Unknown ids refuse before a successor is started.
        // Include the source fold because older campaigns have not yet imported
        // their supplied rulings into the durable ledger.
        let mut successors = None;
        let mut load_owner_answers = |added: &[SpecDecisionRecord]| {
            self.spec_refire_owner_answers_with(
                ports.as_ref(),
                &source,
                None,
                SpecLineageProjection::Refire(&mut successors),
                added,
            )
        };
        let inherited = load_owner_answers(&[])?;
        let withdrawals =
            resolve_requested_withdrawals(&inherited, &document, requested_withdrawals)?;
        // A rulings file that repeats an id would fail the application's
        // ruling_ambiguity guard after it was already recorded; refuse it here.
        let supplied_items = requested_front_matter
            .as_ref()
            .map(|parts| spec_ruling_items(&parts.body))
            .unwrap_or_default();
        if let Some(refusal) = spec_refire_repeated_ruling_id_refusal(&supplied_items) {
            return Err(ManagerOpError::spec_refire_rulings_invalid(refusal));
        }
        let mut supplied_document = document.clone();
        supplied_document
            .sections
            .retain(|key, _| spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION);
        supplied_document.sections.insert(
            SPEC_REFIRE_RULINGS_SECTION.to_string(),
            supplied_items
                .iter()
                .map(|item| item.text.as_str())
                .collect::<Vec<_>>()
                .join("\n\n"),
        );
        // Check every ruling's format before scanning citations, so a malformed
        // replacement quote reports its format error, not a removed path.
        spec_ruling_plan(&supplied_document)?;
        // Refuse ambiguous citations before anything is recorded or any model
        // is called. Mechanical edit bodies can use the recursive directory
        // spelling even though the successor's slice plan does not exist yet.
        if let Some(refusal) = spec_refire_rulings_citation_refusal(&supplied_items) {
            return Err(ManagerOpError::spec_refire_rulings_invalid(refusal));
        }
        let ruling_repeats = spec_refire_ruling_repeats_line(&inherited, &supplied_items);
        let recorded_owner_guidance = supplied_items.iter().any(|item| {
            item.id == SPEC_UNLABELLED_GUIDANCE_ID
                && spec_fenced_ruling_parts(item).is_ok_and(|(_, prose)| !prose.is_empty())
        });
        // A rulings file's `read_only:` replaces the inherited list (an empty
        // list clears it); the fire below checks each path exists again.
        if let Some(read_only) = requested_front_matter
            .as_ref()
            .and_then(|parts| parts.read_only.clone())
        {
            document.read_only = read_only;
        }
        if let Some(mint) = requested_front_matter.as_ref().and_then(|parts| parts.mint) {
            document.mint = mint;
        }
        if let Some(units) = requested_front_matter
            .as_ref()
            .and_then(|parts| parts.fence_units)
        {
            document.fence_units = Some(units);
        }
        let mint = document.mint;
        // Fold shrink suppression deliberately permits open_* sections to disappear in later
        // rounds. A refire must still satisfy the draft pre-gate, so add provenance-only stubs
        // for required sections that the newest-wins union no longer contains.
        ensure_spec_refire_required_sections(&mut document);
        let mut ledger = SpecRefireLedger::load(ports.store(), &source)?;
        let mut current_supplies = ledger.supply_rulings(
            &source,
            &stored_document,
            params
                .rulings
                .as_deref()
                .zip(rulings_file_front_matter.map(|parts| parts.body)),
        );
        if let Some(path) = params.prompt_file.as_deref() {
            // The prompt file's rulings enter the ledger under their own path,
            // like a rulings file's do. A front-matter-only file sets the
            // evidence list and records no ruling.
            if let Some(parts) = prompt_file_front_matter
                .as_ref()
                .filter(|parts| !parts.body.trim().is_empty())
            {
                current_supplies.extend(ledger.supply(path, parts.body.clone(), false));
            }
        }
        if let Some(sections) = edited_sections {
            let used_ids = load_owner_answers(ledger.added())?
                .iter()
                .flat_map(|decision| spec_ruling_items(&refire_record_ruling_text(decision)))
                .map(|item| item.id)
                .collect::<BTreeSet<_>>();
            let id = (0..=9999)
                .map(|n| format!("EDIT{n}"))
                .find(|id| !used_ids.contains(id))
                .ok_or_else(|| {
                    ManagerOpError::invalid("edited draft ruling identities exhausted")
                })?;
            let mut body = format!("{id}. Replace sections from the edited draft verbatim.\n");
            for (section, text) in sections {
                body.push_str(&format!(
                    "```replace-section\n{}\n```\n",
                    json!({"section": section, "text": text})
                ));
            }
            let path = params.draft.as_deref().unwrap_or_default();
            current_supplies.extend(ledger.supply(path, body, false));
        }
        // An inline ruling is the owner's own text, kept byte for byte. Only a
        // leading front-matter block is control rather than ruling, so a prompt
        // that has one keeps the body after it, as a rulings file does.
        if let Some(parts) = inline_front_matter.filter(|parts| !parts.body.trim().is_empty()) {
            let text = params.inline_refire_rulings.as_deref().unwrap_or_default();
            let body = if split_front_matter(text).is_some() {
                parts.body
            } else {
                text.to_string()
            };
            current_supplies.extend(ledger.supply("work prompt", body, false));
        }
        ledger.withdraw(&withdrawals);
        let owner_answers = load_owner_answers(ledger.added())?;
        let rulings =
            spec_refire_rulings_for_launch(&owner_answers, &source_id, &current_supplies)?;
        // Assembly must not re-import legacy bodies that the ledger has filtered.
        if !current_supplies.is_empty() || !spec_withdrawn_ruling_ids(&owner_answers)?.is_empty() {
            document
                .sections
                .retain(|key, _| spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION);
        }
        let (root, source_depth) = self.spec_refire_lineage_root(ports.as_ref(), &source)?;
        let refire_number = source_depth + 1;
        // A refire runs in the source campaign's root. Only a root the source's
        // draft named is written into the assembled draft; a source that ran in
        // its caller's directory leaves the key out, so the refire runs in the
        // refiring caller's directory as before. The draft itself is still
        // written under the caller's directory, and the fire admits the carried
        // root again.
        let carried_root = ports
            .store()
            .get_consult(&source_id)
            .map_err(ManagerOpError::store)?
            .map(|consult| (consult.repository_root(), consult.caller_directory))
            .and_then(|(root, caller_directory)| {
                (prefrontal_core::directory_key(&root) != caller_directory).then_some(root)
            });
        require_spec_refire_rulings_for_open_questions(
            &source_id,
            &document,
            rulings.body.as_deref(),
        )?;
        let front_matter_source = if let Some(path) = &params.rulings {
            SpecRefireEvidenceSource::RulingsFrontMatter(path.clone())
        } else if let Some(path) = &params.prompt_file {
            SpecRefireEvidenceSource::PromptFileFrontMatter(path.clone())
        } else {
            SpecRefireEvidenceSource::InlineFrontMatter
        };
        let source_draft = ports
            .store()
            .get_spec_draft_snapshot(&source_id)
            .map_err(ManagerOpError::store)?;
        let slice_demand = spec_draft_slice_demand(source_draft.as_ref())?
            .with_overrides(edited_demand.unwrap_or_default())
            .with_overrides(
                requested_front_matter
                    .map(|parts| parts.slice_demand)
                    .unwrap_or_default(),
            );
        // Rulings front matter adds its entries to the inherited list unless it
        // says `replace: true`; a replacing list is used as written, even when
        // empty. Keep the inherited list for the receipt's entry diff.
        let declared_includes = spec_refire_inherited_includes(source_draft.as_ref(), &root);
        let (evidence_includes, evidence_replaced, evidence_source) = match requested_evidence {
            None => (
                declared_includes.clone(),
                false,
                SpecRefireEvidenceSource::SourceDraft(source_id.clone()),
            ),
            Some(evidence) if evidence.replace => (evidence.include, true, front_matter_source),
            Some(evidence) => (
                spec_refire_added_includes(&declared_includes, evidence.include),
                false,
                SpecRefireEvidenceSource::SourceDraftPlus {
                    source_id: source_id.clone(),
                    front_matter: Box::new(front_matter_source),
                },
            ),
        };
        // Assembly and path selection are read-only. The draft bytes are written only after the
        // consult row commits below, so every validation failure leaves the drafts directory
        // unchanged.
        let draft = assemble_spec_refire_draft(
            &params.caller_directory,
            &root,
            &source_id,
            refire_number,
            params.rounds_cap.unwrap_or(source.spec_round_cap),
            &document,
            rulings.body.as_deref(),
            params.mode != SpecRefireMode::MintOnly && root_draft_declares_validation_only(&root),
            carried_integration_ref.as_deref(),
            carried_root.as_deref(),
            &evidence_includes,
            &slice_demand,
        )?;
        let section_breakdown =
            spec_refire_section_byte_breakdown(&document, rulings.body.as_deref());
        // Refires consume a campaign's own folded bytes. Checking those bytes
        // before merge could make a parked candidate unreachable; check when the
        // next merge produces a candidate so consolidation can run.
        let _ = section_breakdown;
        let draft_path = draft.planned_path()?;
        params.prompt = format!("draft: {}", draft_path.display());
        params.requested_kind = Some("spec".to_string());
        params.refire = None;
        params.rulings = None;
        params.inline_refire_rulings = None;
        params.draft = None;
        params.rounds_cap = None;
        // The assembled draft's front matter now carries the ref; the fire path
        // reads it from there, exactly as it does for a hand-written draft.
        params.integration_ref = None;
        params.unnamed_integration_ref = source
            .integration_ref
            .clone()
            .filter(|_| explicit_integration_ref.is_none())
            .filter(|branch| {
                is_unnamed_integration_ref(&source_snapshot.consult.prompt_json, branch)
            });
        params.evidence_reused_from = self.spec_refire_evidence_reuse_source(
            ports.as_ref(),
            &source,
            &params.caller_directory,
        )?;
        params.evidence_include_replaced = evidence_replaced;
        params.evidence_include_inherited = declared_includes.clone();
        params.evidence_include_source = Some(evidence_source.describe());
        // Ruling-only refires keep their source's snapshot. An owner integrate
        // explicitly requests a new tree, including when it selects the same
        // branch again; like an explicit refire ref, it resolves the current tip.
        let integrated_since_pin = prompt_lineage_id(
            &source_snapshot.consult.prompt_json,
            "specEvidenceRepinIntegrationRef",
        )
        .is_some_and(|reference| source.integration_ref.as_deref() == Some(reference.as_str()));
        let source_head = ports
            .store()
            .get_consult(&source_id)
            .map_err(ManagerOpError::store)?
            .map(|consult| (consult.evidence_ref, consult.evidence_head_sha));
        let source_evidence_pin = match source_head.clone() {
            Some((Some(revision), Some(head_sha)))
                if !revision.is_empty() && !head_sha.is_empty() =>
            {
                Some(InheritedEvidencePin { revision, head_sha })
            }
            _ => None,
        };
        params.inherited_evidence_pin = source_evidence_pin
            .clone()
            .filter(|_| explicit_integration_ref.is_none() && !integrated_since_pin);
        // Reused evidence was gathered at the source's commit. When the refire
        // will pin a different commit (its own integration ref, or the carried
        // ref of a source that pinned HEAD, now pointing elsewhere), reusing it
        // would label old evidence with the new commit, so the refire gathers
        // afresh there and re-freezes its include files at that commit. A ref
        // that does not resolve is left for the fire to refuse by name.
        let successor_commit = if params.inherited_evidence_pin.is_none() {
            let campaign_root = carried_root.as_deref().unwrap_or(&params.caller_directory);
            carried_integration_ref.as_deref().and_then(|reference| {
                prefrontal_base::worktree::repository_ref_sha(campaign_root, reference).ok()
            })
        } else {
            None
        };
        let source_commit = source_head.and_then(|(_, head_sha)| head_sha);
        let gathers_afresh = params.evidence_reused_from.is_some()
            && successor_commit.is_some()
            && successor_commit != source_commit;
        if gathers_afresh {
            params.evidence_reused_from = None;
        }
        let notice_source_id = source_id.clone();
        // A mint-only fire is recorded in the consult's prompt (mode, source, and
        // caller session). Its campaign row does not exist until classification
        // promotes it, which is when the fire is written as the campaign's own
        // owner answer (see `record_spec_mint_only_fire_decision`).
        params.refired_from = Some(source_id);
        params.refire_ledger_entries = ledger.into_inserts();
        let mut receipt = self
            .start_athena_request_with_post_commit(
                ports.clone(),
                params,
                "athena.consult",
                Some((draft, draft_path)),
            )
            .await?;
        if let Some(pin) = self.spec_refire_evidence_pin_notice(
            ports.as_ref(),
            &receipt,
            &notice_source_id,
            source_evidence_pin.as_ref(),
            explicit_integration_ref.is_some(),
            integrated_since_pin,
            gathers_afresh,
        )? {
            receipt["evidencePin"] = json!(pin);
        }
        // Name the evidence list the new campaign runs on and where it came from,
        // so an inherited list that no longer fits is visible before any round.
        let consult = receipt
            .get("consultId")
            .and_then(Value::as_str)
            .map(|consult_id| ports.store().get_consult(consult_id))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten();
        let includes = consult
            .as_ref()
            .map(|consult| {
                serde_json::from_str::<Vec<EvidenceIncludeRecord>>(&consult.evidence_includes_json)
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        let source_includes = consult
            .as_ref()
            .and_then(|consult| evidence_reused_from_prompt(&consult.prompt_json))
            .map(|source_id| ports.store().get_consult(&source_id))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten()
            .map(|source| {
                serde_json::from_str::<Vec<EvidenceIncludeRecord>>(&source.evidence_includes_json)
                    .unwrap_or_default()
            })
            .unwrap_or_default()
            .into_iter()
            .map(|record| (record.path.clone(), record))
            .collect::<std::collections::HashMap<_, _>>();
        let (kept, fresh): (Vec<_>, Vec<_>) = includes
            .iter()
            .filter(|record| record.is_frozen())
            .partition(|record| {
                source_includes
                    .get(&record.path)
                    .is_some_and(|source| source == *record)
            });
        let repo_root = consult
            .as_ref()
            .map(|consult| PathBuf::from(consult.repository_root()))
            .unwrap_or_default();
        let mut evidence_in_force = spec_refire_evidence_line(
            &evidence_includes,
            &declared_includes,
            &evidence_source,
            &includes,
            &repo_root,
            &fresh,
            &kept,
        );
        let skipped_count = includes
            .iter()
            .filter(|record| record.skip_reason.is_some())
            .count();
        if skipped_count > 0 {
            receipt["skippedFiles"] = json!(skipped_count);
        }
        let skipped = includes.iter().filter_map(|record| {
            let reason = record.skip_reason.as_deref()?;
            if record.spec_start_skip_reason().is_some() {
                return None;
            }
            let path = record
                .foreign
                .as_ref()
                .map_or(record.path.as_str(), |source| source.original_path.as_str());
            Some((path, reason))
        });
        let skipped_count = skipped.clone().count();
        if skipped_count > 0 {
            let names = skipped
                .take(20)
                .map(|(path, reason)| format!("{path}: {reason}"))
                .collect::<Vec<_>>()
                .join(", ");
            let more = if skipped_count > 20 {
                format!(", and {} more", skipped_count - 20)
            } else {
                String::new()
            };
            evidence_in_force.push_str(&format!(
                "\nNot frozen, so slices won't get them ({skipped_count}): {names}{more}"
            ));
        }
        receipt["evidenceInForce"] = json!(evidence_in_force);
        receipt["includeEntries"] = json!(evidence_includes.len());
        receipt["includedFiles"] = json!(declared_frozen_records(&includes).count());
        receipt["recordedChairRulingRecords"] = json!(rulings.counts.records);
        receipt["recordedChairRulingItems"] = json!(rulings.counts.items);
        if let Some(consult) = receipt
            .get("consultId")
            .and_then(Value::as_str)
            .map(|id| ports.store().get_consult(id))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten()
        {
            let folder = self.report_folder(ports.as_ref(), &consult).await;
            receipt["rulingApplicationReportPath"] = json!(
                existing_spec_ruling_application_report_path(&folder.path, &consult.consult_id)
                    .to_string_lossy()
            );
        }
        receipt["mintInForce"] = json!(mint.display_line());
        if let Some(line) = ruling_repeats {
            receipt["rulingRepeats"] = json!(line);
        }
        if recorded_owner_guidance {
            receipt["rulingRecordings"] = json!("Unnumbered ruling prose was recorded as owner guidance (owner-guidance). Section-edit fences apply as written and are not part of it.");
        }
        Ok(receipt)
    }

    /// The refire reply's line naming the commit the successor reads its evidence
    /// at, and whether that commit was kept from the source or resolved anew from
    /// the refire's own integration ref or an owner integrate, and whether the
    /// source's gathered evidence was left behind because the commit changed.
    /// None when the successor pinned no ref.
    pub fn spec_refire_evidence_pin_notice(
        &self,
        ports: &dyn CampaignPorts,
        receipt: &Value,
        source_id: &str,
        source_pin: Option<&InheritedEvidencePin>,
        explicit_integration_ref: bool,
        integrated_since_pin: bool,
        gathers_afresh: bool,
    ) -> Result<Option<String>, ManagerOpError> {
        let Some(consult_id) = receipt.get("consultId").and_then(Value::as_str) else {
            return Ok(None);
        };
        let Some(consult) = ports
            .store()
            .get_consult(consult_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(None);
        };
        let (Some(revision), Some(head_sha)) = (consult.evidence_ref, consult.evidence_head_sha)
        else {
            return Ok(None);
        };
        let previous = source_pin
            .map(|pin| {
                format!(
                    "; source campaign {source_id} read {} @ {}",
                    pin.revision, pin.head_sha
                )
            })
            .unwrap_or_default();
        let afresh = if gathers_afresh || source_pin.is_some_and(|pin| pin.head_sha != head_sha) {
            "; the source's gathered evidence is from another commit, so evidence is gathered afresh and include files are re-frozen at this one"
        } else {
            ""
        };
        Ok(Some(if explicit_integration_ref {
            format!("evidence ref: {revision} @ {head_sha}, resolved from this refire's integration_ref{previous}{afresh}")
        } else if integrated_since_pin {
            format!("evidence ref: {revision} @ {head_sha}, the current tip of the integration branch set by work integrate{previous}{afresh}")
        } else if source_pin.is_some_and(|pin| pin.head_sha == head_sha) {
            format!("evidence ref: {revision} @ {head_sha}, kept from source campaign {source_id}; refire with integration_ref to pin a newer commit")
        } else {
            format!("evidence ref: {revision} @ {head_sha}{afresh}")
        }))
    }

    /// Return every recorded owner answer and supplied ruling in lineage order. The root campaign's
    /// oldest answer is first and the source campaign's newest answer is last, so
    /// later chair decisions remain the final normative text in the refire.
    pub fn spec_refire_owner_answers(
        &self,
        ports: &dyn CampaignPorts,
        source: &CampaignRecord,
    ) -> Result<Vec<SpecDecisionRecord>, ManagerOpError> {
        self.spec_refire_owner_answers_viewed_by(ports, source, None)
    }

    /// `spec_refire_owner_answers` for a view of the successor `viewer`, which
    /// keeps the rulings that successor's own refire supplied even when its
    /// application failed.
    pub fn spec_refire_owner_answers_viewed_by(
        &self,
        ports: &dyn CampaignPorts,
        source: &CampaignRecord,
        viewer: Option<&str>,
    ) -> Result<Vec<SpecDecisionRecord>, ManagerOpError> {
        self.spec_refire_owner_answers_with(ports, source, viewer, SpecLineageProjection::Full, &[])
    }

    /// `added` holds entries of the source's own ledger that are not stored yet. They
    /// read as they will once their successor exists.
    fn spec_refire_owner_answers_with(
        &self,
        ports: &dyn CampaignPorts,
        source: &CampaignRecord,
        viewer: Option<&str>,
        projection: SpecLineageProjection<'_>,
        added: &[SpecDecisionRecord],
    ) -> Result<Vec<SpecDecisionRecord>, ManagerOpError> {
        let mut answers = Vec::new();
        let mut lineage =
            spec_lineage_decisions_with(ports.store().as_ref(), source, viewer, projection)?;
        if let Some(own) = lineage.last_mut() {
            own.extend_from_slice(added);
            own.sort_by_key(|decision| (decision.round_index, decision.seq));
        }
        for mut decisions in lineage {
            // A legacy draft projection follows its ancestors' decisions but precedes
            // owner answers recorded during this campaign's own rounds.
            decisions.sort_by_key(|decision| {
                !decision
                    .trigger
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<Value>(s).ok())
                    .is_some_and(|p| p["provenance"] == "legacy_generated_section")
            });
            let answer_time_rulings = decisions
                .iter()
                .filter(|decision| is_answer_time_ruling_projection(decision))
                .map(|decision| {
                    (
                        decision.round_index,
                        decision.payload_text.trim().to_string(),
                    )
                })
                .collect::<BTreeSet<_>>();
            answers.extend(
                decisions
                    .into_iter()
                    .filter(|decision| {
                        matches!(
                            decision.kind,
                            SpecDecisionKind::OwnerAnswer | SpecDecisionKind::SuppliedRuling
                        ) || decision.trigger.as_deref() == Some(SPEC_RULING_WITHDRAWAL_TRIGGER)
                    })
                    // Refire copies are permissions, not fresh chair text. The original
                    // answer is already in the lineage; replaying its copy could undo
                    // a newer prompt ruling. A mint-only fire adds no ruling either.
                    .filter(|decision| {
                        decision.kind != SpecDecisionKind::OwnerAnswer
                            || !decision.trigger.as_deref().is_some_and(|trigger| {
                                trigger.starts_with("refire_from:")
                                    || trigger.starts_with(SPEC_MINT_ONLY_FIRE_TRIGGER_PREFIX)
                            })
                    })
                    .filter(|decision| {
                        if decision.kind != SpecDecisionKind::OwnerAnswer {
                            return true;
                        }
                        let body = owner_answer_ruling_text(decision);
                        // The answer-time record carries the same ruling whether
                        // the owner parked, continued or asked to mint.
                        !body.is_empty()
                            && !answer_time_rulings.contains(&(decision.round_index, body))
                    }),
            );
        }
        Ok(answers)
    }

    pub fn spec_recorded_chair_ruling_counts(
        &self,
        ports: &dyn CampaignPorts,
        campaign: &CampaignRecord,
    ) -> Result<SpecChairRulingCounts, ManagerOpError> {
        let source = match campaign.refired_from.as_deref() {
            Some(source_id) => ports
                .store()
                .get_campaign(source_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "spec refire {} is missing source campaign {source_id}",
                        campaign.campaign_id
                    ))
                })?,
            None => campaign.clone(),
        };
        Ok(SpecChairRulingCounts::of_records(
            &self.spec_refire_owner_answers_viewed_by(
                ports,
                &source,
                Some(&campaign.campaign_id),
            )?,
        ))
    }

    /// Return the original campaign and the number of refires between it and this
    /// campaign. The visited-set turns a corrupt lineage cycle into a typed refusal
    /// instead of looping while trying to publish a wake or assemble another draft.
    pub fn spec_refire_lineage_root(
        &self,
        ports: &dyn CampaignPorts,
        campaign: &CampaignRecord,
    ) -> Result<(CampaignRecord, usize), ManagerOpError> {
        let mut root = campaign.clone();
        let mut depth = 0;
        let mut seen = BTreeSet::from([campaign.campaign_id.clone()]);
        while let Some(parent_id) = root.refired_from.clone() {
            if !seen.insert(parent_id.clone()) {
                return Err(ManagerOpError::corrupt(format!(
                    "spec refire lineage for {} contains a cycle at {parent_id}",
                    campaign.campaign_id
                )));
            }
            root = ports
                .store()
                .get_campaign(&parent_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "spec refire lineage for {} is missing ancestor {parent_id}",
                        campaign.campaign_id
                    ))
                })?;
            depth += 1;
        }
        Ok((root, depth))
    }

    pub fn spec_refire_evidence_reuse_source(
        &self,
        ports: &dyn CampaignPorts,
        source: &CampaignRecord,
        _caller_directory: &str,
    ) -> Result<Option<String>, ManagerOpError> {
        let source_consult = ports
            .store()
            .get_consult(&source.campaign_id)
            .map_err(ManagerOpError::store)?;
        let Some(source_consult) = source_consult else {
            return Ok(None);
        };
        // A pinned SHA proves the fire happened, not that anything was gathered:
        // a source that died in gather has a SHA and zero units. Reusing that
        // store would close the refire's delta gather and terminalize it
        // evidence_starved with zero attempts. Reuse only a completed gather
        // with units; otherwise the refire gathers fresh.
        let gathered = source_consult.evidence_head_sha.is_some()
            && source_consult.gather_done_at.is_some()
            && !ports
                .store()
                .list_consult_evidence(&source.campaign_id, None)
                .map_err(ManagerOpError::store)?
                .is_empty();
        if !gathered {
            return Ok(None);
        }
        // Refires inherit the source snapshot rather than comparing it with a mutable HEAD.
        // Included uncommitted bytes have no equivalent in a later checkout and must stay tied
        // to the original SHA and manifest.
        Ok(Some(source.campaign_id.clone()))
    }

    pub fn spec_refire_wake_label(
        &self,
        ports: &dyn CampaignPorts,
        campaign: &CampaignRecord,
    ) -> Result<Option<String>, ManagerOpError> {
        if campaign.refired_from.is_none() {
            return Ok(None);
        }
        let (root, depth) = self.spec_refire_lineage_root(ports, campaign)?;
        Ok(Some(format!(
            "Lineage: refire {depth} of {}.",
            root.campaign_id
        )))
    }

    /// End a spec consult as failed and tell its owner in the same transaction. The
    /// report is written before and put in place right after, because SQLite has no
    /// filesystem transaction; if the program stops in between, the next start
    /// writes it.
    pub async fn cancel_spec_and_publish_failure(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        expected_phase: CampaignPhase,
        reason: &str,
    ) -> Result<MutationOutcome, ManagerOpError> {
        // A notice that can't be built must not keep the campaign alive.
        let prepared = self
            .prepare_spec_failure(ports, snapshot, reason)
            .await
            .map_err(|error| {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: the failure notice of {} could not be prepared: {}",
                    snapshot.consult.consult_id, error.message
                )
            })
            .ok();
        let outcome = ports
            .store()
            .cancel_spec_with_notice(
                &snapshot.consult.consult_id,
                expected_phase,
                snapshot.consult.phase_epoch,
                reason,
                prepared
                    .as_ref()
                    .map(|(_, notice)| notice)
                    .filter(|_| reason != prefrontal_core_store::replaced_computer::CODE),
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error))?;
        if outcome == MutationOutcome::Applied {
            match prepared {
                Some((staged, _)) => self.note_report_publication(
                    ports,
                    &snapshot.consult.consult_id,
                    staged.and_then(StagedConsultOutput::publish),
                ),
                None => {
                    self.ensure_spec_failure_report(ports, snapshot, reason)
                        .await
                }
            }
            self.reclaim_consult_evidence_worktree(&snapshot.consult)
                .await;
        }
        Ok(outcome)
    }

    /// End an owner-loop park that nothing can move any more. The owner answered
    /// park, split or refire-with-rulings (or the ask expired into a coerced
    /// park), so the campaign itself has no next step: only an owner refire
    /// could continue it, and refiring a failed source is admitted the same way.
    /// Before this, such a campaign waited in fanout forever and read as running.
    /// A park whose ask is still open, or whose refire successor is live, keeps
    /// waiting. Returns whether this drive ended the campaign.
    pub async fn end_spec_owner_loop_park_with_no_way_forward(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let campaign_id = &snapshot.consult.consult_id;
        let Some(campaign) = ports
            .store()
            .get_campaign(campaign_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(false);
        };
        if campaign.holding_reason != Some(SpecHoldingReason::EscalationParked)
            || campaign.phase != CampaignPhase::Fanout
            || ports
                .store()
                .live_spec_refire_successor(campaign_id)
                .map_err(ManagerOpError::store)?
                .is_some()
        {
            return Ok(false);
        }
        let decision_round = snapshot.consult.round.saturating_sub(1).max(0);
        let ask_id = spec_owner_loop_ask_id(snapshot, decision_round);
        let Some(ask) = AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        else {
            return Ok(false);
        };
        let settled_at = [ask.consumed_at, ask.auto_proceeded_at, ask.canceled_at]
            .into_iter()
            .flatten()
            .max();
        // The owner usually refires within minutes of a park answer, and a
        // refire promotes over a parked source; give that a day before ending.
        let Some(settled_at) = settled_at else {
            return Ok(false);
        };
        if owner_available_ms(ports.store().as_ref(), &ask, settled_at, now_ms())?
            < OWNER_PARK_REFIRE_GRACE_MS
        {
            return Ok(false);
        }
        let answers = ports
            .store()
            .list_spec_decisions(campaign_id)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .filter(|decision| {
                decision.round_index == decision_round
                    && decision.kind == SpecDecisionKind::OwnerAnswer
            })
            .collect::<Vec<_>>();
        // The default is only the latest decision until the owner answers.
        let decision = answers
            .iter()
            .rev()
            .find(|decision| decision.actor == "campaign_owner")
            .or_else(|| answers.last());
        let reason = match decision {
            Some(decision) if decision.verdict == Some(SpecDecisionVerdict::Escalate) => {
                let payload =
                    serde_json::from_str::<Value>(&decision.payload_text).unwrap_or(Value::Null);
                match payload["decision"].as_str() {
                    Some("split_campaign") => "owner_split_campaign",
                    Some("refire_with_consolidating_rulings") => "owner_chose_refire_with_rulings",
                    _ if payload["expired"] == json!(true) => "owner_park_ask_expired",
                    _ => "owner_parked_for_rulings",
                }
            }
            // A continue or fold answer moves the campaign on its own path.
            Some(_) => return Ok(false),
            None if ask.canceled_at.is_some() => "owner_park_ask_canceled",
            None => return Ok(false),
        };
        // Recording the answer above may have moved the consult's epoch; fence on
        // the row as it is now.
        let Some(current) = ports
            .store()
            .get_consult_snapshot(campaign_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(false);
        };
        let outcome = self
            .cancel_spec_and_publish_failure(ports, &current, CampaignPhase::Fanout, reason)
            .await?;
        Ok(matches!(outcome, MutationOutcome::Applied))
    }

    /// End a ruling-application park that nothing can move any more: its ask was
    /// answered with anything but accepting the candidate (or was cancelled), so
    /// only an owner refire could continue the campaign, and a failed source
    /// refires the same way. Before this, such a campaign waited forever. An open
    /// ask, or a live refire successor, keeps the park. Returns whether this
    /// drive ended the campaign.
    pub async fn end_spec_ruling_park_with_no_way_forward(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        expected_phase: CampaignPhase,
    ) -> Result<bool, ManagerOpError> {
        let campaign_id = &snapshot.consult.consult_id;
        // Re-read: a refused accept reopens the ask, which then waits on the owner.
        let Some(ask) = AskStore::get(
            ports.store().as_ref(),
            &spec_ruling_application_park_ask_id(campaign_id),
        )
        .map_err(|error| ManagerOpError::store(error.to_string()))?
        else {
            return Ok(false);
        };
        let reason = if ask.canceled_at.is_some() {
            "ruling_application_park_ask_canceled"
        } else if ask.answer.is_none() {
            return Ok(false);
        } else {
            match spec_recovery_recorded_option(&ask) {
                Some(SPEC_RULING_ACCEPT_CANDIDATE_OPTION) => return Ok(false),
                Some("supply corrected rulings and refire") => {
                    "owner_chose_ruling_application_refire"
                }
                _ => "owner_kept_ruling_application_park",
            }
        };
        if ports
            .store()
            .live_spec_refire_successor(campaign_id)
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            return Ok(false);
        }
        // As for an owner-loop park: an owner who answered is likely to refire
        // soon, and a refire promotes over a parked source. Give that a day.
        let decided_at = [ask.answered_at, ask.canceled_at]
            .into_iter()
            .flatten()
            .max()
            .unwrap_or(ask.asked_at);
        if owner_available_ms(ports.store().as_ref(), &ask, decided_at, now_ms())?
            < OWNER_PARK_REFIRE_GRACE_MS
        {
            return Ok(false);
        }
        let Some(current) = ports
            .store()
            .get_consult_snapshot(campaign_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(false);
        };
        let outcome = self
            .cancel_spec_and_publish_failure(ports, &current, expected_phase, reason)
            .await?;
        Ok(matches!(outcome, MutationOutcome::Applied))
    }

    /// A failed refire may never have promoted, so its own fold is not the place
    /// to recover. Report the predecessor's current store state and name the next
    /// owner action in both the durable failure artifact and the caller wake.
    pub fn spec_refire_failure_recovery(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Result<String, ManagerOpError> {
        let Some(source_id) = refired_from_from_prompt(&consult.prompt_json) else {
            return Ok(String::new());
        };
        let Some(source) = ports
            .store()
            .get_campaign(&source_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(format!("Refire source {source_id} is missing. Restore the source or fire a new spec draft; retrying this successor cannot recover it."));
        };
        let successor = ports
            .store()
            .live_spec_refire_successor(&source_id)
            .map_err(ManagerOpError::store)?
            .filter(|id| id != &consult.consult_id);
        let parked = ports
            .store()
            .spec_resume_reminder_source_is_parked(&source_id)
            .map_err(ManagerOpError::store)?;
        let action = if let Some(successor) = successor {
            format!("Follow successor {successor}; do not refire the source while that successor is live.")
        } else if source.phase == CampaignPhase::Superseded {
            format!(
                "Follow the recorded successor ({}); do not refire this superseded source.",
                source
                    .terminal_outcome
                    .as_deref()
                    .unwrap_or("see spec status")
            )
        } else if parked || source.phase.is_terminal() {
            format!("Refire the source, not this failed successor: work(action=\"spec\", id=\"{source_id}\", prompt=\"<the same rulings>\"). Use a rounds refire to review missing content; preserve the intended integration_ref and rounds in prompt front matter.")
        } else {
            format!("Wait for the source's owner recovery ask, or cancel the source, then run work(action=\"spec\", id=\"{source_id}\", prompt=\"<the same rulings>\"). Do not refire this failed successor.")
        };
        Ok(format!("Refire source {source_id}: phase={}, holding_reason={}; owner_parked={parked}. {action}",
            source.phase.token(), source.holding_reason.map(|holding| holding.token()).unwrap_or("none")))
    }

    /// A campaign fired with `validation_only: true` that ran its rounds and
    /// closed Done holds a settled fold and no owner decision, because nothing
    /// asked the owner anything. Its mint-only refire needs no inherited
    /// decision: mint authorizes itself on a clean fold and parks for the owner
    /// on a blocked one, exactly as a first fire would.
    pub fn spec_source_is_validation_only_settled(
        &self,
        ports: &dyn CampaignPorts,
        source: &CampaignRecord,
    ) -> Result<bool, ManagerOpError> {
        if source.phase != CampaignPhase::Done {
            return Ok(false);
        }
        Ok(ports
            .store()
            .get_spec_validation(&source.campaign_id)
            .map_err(ManagerOpError::store)?
            .is_some_and(|marker| marker.validation_only))
    }

    pub fn inherit_refire_owner_decision(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        mint_only: bool,
    ) -> Result<(), ManagerOpError> {
        let Some(source_id) = refired_from_from_prompt(&snapshot.consult.prompt_json) else {
            return if mint_only {
                Err(ManagerOpError::corrupt(
                    "mint-only refire lost its source campaign",
                ))
            } else {
                Ok(())
            };
        };
        if mint_only {
            if !self.spec_mint_only_source_authorized(ports, &source_id)? {
                return Err(ManagerOpError::mint_only_requires_owner_decision(
                    &source_id,
                ));
            }
            return self.record_spec_mint_only_fire_decision(
                ports,
                &snapshot.consult.consult_id,
                &source_id,
                snapshot.consult.caller_session.as_deref(),
                snapshot.consult.created_at,
            );
        }
        let source = ports
            .store()
            .latest_spec_decision(&source_id, SpecDecisionKind::OwnerAnswer)
            .map_err(ManagerOpError::store)?;
        let Some(source) = source else {
            return Ok(());
        };
        // A normal refire keeps a copy of the source's answer as provenance for its
        // readers. The copy authorises nothing on this campaign: the mint rule
        // skips rows whose trigger names the refire source.
        self.record_spec_owner_loop_decision(
            ports,
            InsertSpecDecisionInput {
                campaign_id: snapshot.consult.consult_id.clone(),
                round_index: source.round_index,
                kind: SpecDecisionKind::OwnerAnswer,
                verdict: source.verdict,
                trigger: Some(format!("refire_from:{source_id}")),
                trajectory_json: source.trajectory_json,
                novelty_rate: source.novelty_rate,
                chair_supply_ids_json: source.chair_supply_ids_json,
                section_citations_json: source.section_citations_json,
                payload_text: source.payload_text,
                actor: source.actor,
                created_at_ms: now_ms(),
            },
        )?;
        Ok(())
    }

    /// Once classification promotes a mint-only refire into its campaign row,
    /// record the fire as that campaign's own owner answer. Other consults are
    /// left alone.
    pub fn record_promoted_spec_mint_only_fire(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Result<(), ManagerOpError> {
        if !spec_is_mint_only_refire(consult) {
            return Ok(());
        }
        let Some(source_id) = refired_from_from_prompt(&consult.prompt_json) else {
            return Ok(());
        };
        self.record_spec_mint_only_fire_decision(
            ports,
            &consult.consult_id,
            &source_id,
            consult.caller_session.as_deref(),
            consult.created_at,
        )
    }

    /// Record the explicit refire as the owner's decision to plan and mint from
    /// the stored spec. Promotion and the end of evidence gathering both record
    /// it so recovery can resume at either point. The source id, firing session
    /// and durable fire time keep those repeated writes identical and deduplicated.
    pub fn record_spec_mint_only_fire_decision(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        source_id: &str,
        firing_session: Option<&str>,
        fired_at_ms: i64,
    ) -> Result<(), ManagerOpError> {
        self.record_spec_owner_loop_decision(
            ports,
            InsertSpecDecisionInput {
                campaign_id: campaign_id.to_string(),
                round_index: 0,
                kind: SpecDecisionKind::OwnerAnswer,
                verdict: Some(SpecDecisionVerdict::FoldAndMint),
                trigger: Some(format!("{SPEC_MINT_ONLY_FIRE_TRIGGER_PREFIX}{source_id}")),
                trajectory_json: "[]".to_string(),
                novelty_rate: None,
                chair_supply_ids_json: "[]".to_string(),
                section_citations_json: "[]".to_string(),
                payload_text: json!({
                    "decision": "fold_and_mint",
                    "answer": format!("mint-only refire of {source_id}"),
                    "source_campaign": source_id,
                    "firing_session": firing_session,
                    "fired_at_ms": fired_at_ms,
                })
                .to_string(),
                actor: "campaign_owner".to_string(),
                created_at_ms: now_ms(),
            },
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SpecRefireMode {
    #[default]
    Full,
    MintOnly,
}

pub(super) fn owner_ruling_list_intro(line: &str) -> bool {
    let line = line.trim_start().trim_start_matches('#').trim_start();
    let line = line.to_ascii_lowercase();
    let line = line.strip_prefix("chair ").unwrap_or(&line);
    ["rulings:", "rulings (", "rulings follow"]
        .iter()
        .any(|prefix| line.starts_with(prefix))
}

pub(super) fn explicit_owner_ruling_number(line: &str) -> Option<&str> {
    let line = line
        .trim_start()
        .trim_start_matches(['-', '*', '#'])
        .trim_start();
    let (label, rest) = line.split_at_checked("ruling ".len())?;
    if !label.eq_ignore_ascii_case("ruling ") {
        return None;
    }
    let (number, suffix) = rest.split_at(rest.bytes().take_while(u8::is_ascii_digit).count());
    let suffix = suffix.trim_start();
    (!number.is_empty() && (suffix.is_empty() || suffix.starts_with([':', '(', '-', '.', ')'])))
        .then_some(number)
}

pub(super) fn markdown_ruling_number(content: &str) -> Option<&str> {
    let (number, suffix) = content.split_at(content.bytes().take_while(u8::is_ascii_digit).count());
    let body = suffix.strip_prefix('.')?;
    (!number.is_empty() && body.starts_with(char::is_whitespace)).then_some(number)
}

/// A numbered list at the start of an owner answer does not need a `Rulings:`
/// heading. Later lists, nested lists, and numbers inside fences are body text.
pub(super) fn leading_owner_ruling_markers(text: &str) -> Vec<(usize, &str)> {
    let Some(first) = text.lines().find(|line| !line.trim().is_empty()) else {
        return Vec::new();
    };
    let indent = first.len() - first.trim_start().len();
    if !markdown_ruling_number(first.trim_start()).is_some_and(|number| number.len() <= 4) {
        return Vec::new();
    }

    let mut markers = Vec::new();
    let mut offset = 0;
    let mut fenced = false;
    let mut blank = false;
    for line in text.split_inclusive('\n') {
        let start = offset;
        offset += line.len();
        let content = line.trim_start();
        if content.is_empty() {
            blank = true;
            continue;
        }
        let line_indent = line.len() - content.len();
        if content.starts_with("```") {
            fenced = !fenced;
        } else if let Some(number) = markdown_ruling_number(content)
            .filter(|number| !fenced && line_indent == indent && number.len() <= 4)
        {
            markers.push((start, number));
        } else if !markers.is_empty() && !fenced && blank && line_indent <= indent {
            break;
        }
        blank = false;
    }
    markers
}

/// The refire draft uses the existing `R<number>` key syntax. Keep the original
/// answer in the ledger and give its implicit ruling list explicit keys only in
/// the refire view.
pub(super) fn keyed_owner_ruling_text(text: &str) -> std::borrow::Cow<'_, str> {
    let markers = leading_owner_ruling_markers(text);
    if markers.is_empty() {
        return text.into();
    }
    let mut keyed = String::with_capacity(text.len() + markers.len());
    let mut copied = 0;
    for (start, _) in markers {
        let at = text.len() - text[start..].trim_start().len();
        keyed.push_str(&text[copied..at]);
        keyed.push('R');
        copied = at;
    }
    keyed.push_str(&text[copied..]);
    keyed.into()
}

pub fn inline_rulings_from_answer_text(answer: &str) -> Option<String> {
    if !leading_owner_ruling_markers(answer).is_empty() {
        return Some(answer.trim().to_string());
    }
    // A heading or label identifies a ruling answer; it is not an offset to
    // slice from. The owner's explanation before the first label can be binding.
    let mut fenced = false;
    answer
        .lines()
        .any(|line| {
            if line.trim_start().starts_with("```") {
                fenced = !fenced;
            }
            !fenced
                && (owner_ruling_list_intro(line)
                    || ruling_paragraph_id(line).is_some()
                    || explicit_owner_ruling_number(line).is_some())
        })
        .then(|| answer.trim().to_string())
}

pub fn inline_rulings_from_park_answer(decision: &SpecDecisionRecord) -> Option<String> {
    if decision.kind != SpecDecisionKind::OwnerAnswer {
        return None;
    }
    let payload = serde_json::from_str::<Value>(&decision.payload_text).ok()?;
    if !matches!(
        payload.get("decision").and_then(Value::as_str),
        Some("park" | "refire_with_consolidating_rulings")
    ) {
        return None;
    }
    inline_rulings_from_answer_text(&owner_answer_ruling_text(decision))
}

pub fn is_answer_time_ruling_projection(decision: &SpecDecisionRecord) -> bool {
    decision.kind == SpecDecisionKind::SuppliedRuling
        && serde_json::from_str::<Value>(decision.trigger.as_deref().unwrap_or(""))
            .ok()
            .and_then(|trigger| {
                trigger
                    .get("provenance")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .as_deref()
            == Some("answer_time")
}

/// True for the answer-time ruling recorded from the text an owner wrote after
/// the option label of an answer that continued the campaign.
pub fn is_owner_guidance_ruling(decision: &SpecDecisionRecord) -> bool {
    is_answer_time_ruling_projection(decision)
        && serde_json::from_str::<Value>(decision.trigger.as_deref().unwrap_or(""))
            .ok()
            .and_then(|trigger| {
                trigger
                    .get("source")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .as_deref()
            == Some(prefrontal_core_store::OWNER_LOOP_GUIDANCE_RULING_SOURCE)
}

/// The normative-ruling id of an answer-time ruling. Owner guidance carries its
/// own suffix so the merge prompt, the reply's ruling_dispositions, and the round
/// report all name it the same recognizable way.
pub fn answer_time_ruling_id(decision: &SpecDecisionRecord) -> String {
    let suffix = if is_owner_guidance_ruling(decision) {
        "guidance"
    } else {
        "projection"
    };
    format!("owner-r{}-s{}-{suffix}", decision.round_index, decision.seq)
}

pub fn answer_time_ruling_bodies(decisions: &[SpecDecisionRecord]) -> BTreeSet<String> {
    decisions
        .iter()
        .filter(|decision| is_answer_time_ruling_projection(decision))
        .map(|decision| decision.payload_text.trim().to_string())
        .filter(|body| !body.is_empty())
        .collect()
}

// Withdrawals are append-only owner override events in the existing decision
// ledger. No section body or old ruling record is erased when authority ends.
pub const SPEC_RULING_WITHDRAWAL_TRIGGER: &str = "ruling_withdrawal";

type SpecRefireSuccessors = BTreeMap<String, Vec<SpecRefireSuccessor>>;

enum SpecLineageProjection<'a> {
    Full,
    Withdrawals,
    Refire(&'a mut Option<SpecRefireSuccessors>),
}

/// Load the ruling ledger of `source`'s lineage, root first. `viewer` names the
/// successor whose own view is being built.
pub fn spec_lineage_decisions(
    store: &AlfonsoCoreStore,
    source: &CampaignRecord,
    viewer: Option<&str>,
) -> Result<Vec<Vec<SpecDecisionRecord>>, ManagerOpError> {
    spec_lineage_decisions_with(store, source, viewer, SpecLineageProjection::Full)
}

fn spec_lineage_decisions_with(
    store: &AlfonsoCoreStore,
    source: &CampaignRecord,
    viewer: Option<&str>,
    projection: SpecLineageProjection<'_>,
) -> Result<Vec<Vec<SpecDecisionRecord>>, ManagerOpError> {
    let mut per_walk_successors = None;
    let (successors, all_sources, withdrawals_only) = match projection {
        SpecLineageProjection::Full => (&mut per_walk_successors, false, false),
        SpecLineageProjection::Withdrawals => (&mut per_walk_successors, false, true),
        SpecLineageProjection::Refire(cache) => (cache, true, false),
    };
    let mut lineage = Vec::new();
    let mut cursor = source.clone();
    let mut seen = BTreeSet::new();
    loop {
        if !seen.insert(cursor.campaign_id.clone()) {
            return Err(ManagerOpError::corrupt(format!(
                "spec refire lineage for {} contains a cycle at {}",
                source.campaign_id, cursor.campaign_id
            )));
        }
        let mut decisions = store
            .list_spec_decisions(&cursor.campaign_id)
            .map_err(ManagerOpError::store)?;
        if withdrawals_only {
            decisions.retain(|d| d.trigger.as_deref() == Some(SPEC_RULING_WITHDRAWAL_TRIGGER));
        }
        lineage.push((cursor.campaign_id.clone(), decisions));
        let Some(parent_id) = cursor.refired_from.as_deref() else {
            break;
        };
        cursor = store
            .get_campaign(parent_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::corrupt(format!(
                    "spec refire lineage for {} is missing ancestor {parent_id}",
                    source.campaign_id
                ))
            })?;
    }
    if successors.is_none() {
        let mut sources = lineage
            .iter()
            .filter(|(_, decisions)| decisions.iter().any(spec_decision_is_refire_supply))
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>();
        if !sources.is_empty() {
            // A refire can add supply entries between walks. Include every source
            // in the first lookup so later walks can classify newly read entries.
            if all_sources {
                sources = lineage.iter().map(|(id, _)| id.as_str()).collect();
            }
            *successors = Some(
                store
                    .list_spec_refire_successors_for_sources(&sources)
                    .map_err(ManagerOpError::store)?,
            );
        }
    }
    Ok(lineage
        .into_iter()
        .rev()
        .map(|(id, mut decisions)| {
            if let Some(successors) = successors.as_ref().and_then(|by_source| by_source.get(&id)) {
                retain_effective_refire_rulings(&mut decisions, successors, viewer);
            }
            decisions
        })
        .collect())
}

/// Entries a refire writes on its source campaign: the supplied rulings file and
/// any withdrawals in its front matter.
pub fn spec_decision_is_refire_supply(decision: &SpecDecisionRecord) -> bool {
    decision.trigger.as_deref() == Some(SPEC_RULING_WITHDRAWAL_TRIGGER)
        || (decision.kind == SpecDecisionKind::SuppliedRuling
            && serde_json::from_str::<Value>(decision.trigger.as_deref().unwrap_or(""))
                .ok()
                .is_some_and(|trigger| trigger["provenance"] == "supplied_file"))
}

/// Fresh rulings replace earlier refire prompts' unlabelled prose and owner
/// context, not numbered rulings or mechanical edits. This projection leaves
/// the durable ledger intact and changes no other decision kind.
fn strip_inherited_refire_guidance(decision: &mut SpecDecisionRecord) {
    if decision.kind != SpecDecisionKind::SuppliedRuling
        || !serde_json::from_str::<Value>(decision.trigger.as_deref().unwrap_or_default())
            .ok()
            .is_some_and(|trigger| {
                matches!(
                    trigger["provenance"].as_str(),
                    Some("supplied_file" | "legacy_generated_section")
                )
            })
    {
        return;
    }
    let (mut items, owner_context) = spec_ruling_items_and_context(&decision.payload_text);
    let mut changed = owner_context.is_some();
    if let Some(guidance) = items
        .iter_mut()
        .find(|item| item.id == SPEC_UNLABELLED_GUIDANCE_ID)
    {
        if let Ok((edits, prose)) = spec_fenced_ruling_parts(guidance) {
            if !prose.is_empty() {
                guidance.text = edits
                    .into_iter()
                    .map(|edit| edit.fence)
                    .collect::<Vec<_>>()
                    .join("\n\n");
                changed = true;
            }
        }
    }
    if changed {
        decision.payload_text = items
            .into_iter()
            .map(|item| item.text)
            .collect::<Vec<_>>()
            .join("\n\n");
    }
}

/// A refire's supplied rulings and withdrawals are recorded on its source campaign
/// together with the successor. They take effect only if the successor's ruling
/// application commits. When the successor records a failed application instead,
/// or its fire was refused before it could run, its fold never changed, so those
/// entries are dropped here on load: the ledger reads exactly as it did before that
/// refire, and the owner's next refire supplies the rulings again. Campaigns that
/// recorded such entries before this filter existed recover the same way, with no
/// store repair.
///
/// An entry belongs to the first successor created at or after it was
/// recorded. Older versions recorded entries before the successor, so a refused
/// refire of theirs left entries that the next successor claims.
/// `viewer` keeps the entries recorded for that one successor,
/// so a failed successor's own views still count the rulings it tried to apply.
fn retain_effective_refire_rulings(
    decisions: &mut Vec<SpecDecisionRecord>,
    successors: &[SpecRefireSuccessor],
    viewer: Option<&str>,
) {
    decisions.retain(|decision| {
        !spec_decision_is_refire_supply(decision)
            || !successors
                .iter()
                .find(|successor| successor.created_at_ms >= decision.created_at_ms)
                .is_some_and(|successor| {
                    successor.ruling_application_failed
                        && viewer != Some(successor.campaign_id.as_str())
                })
    });
}

pub fn spec_withdrawn_ruling_ids(
    decisions: &[SpecDecisionRecord],
) -> Result<BTreeSet<String>, ManagerOpError> {
    let mut ids = BTreeSet::new();
    for decision in decisions
        .iter()
        .filter(|d| d.trigger.as_deref() == Some(SPEC_RULING_WITHDRAWAL_TRIGGER))
    {
        ids.extend(
            serde_json::from_str::<Vec<String>>(&decision.payload_text).map_err(|error| {
                ManagerOpError::corrupt(format!("ruling withdrawal ledger: {error}"))
            })?,
        );
    }
    Ok(ids)
}

pub fn spec_active_ruling_text(text: &str, withdrawn: &BTreeSet<String>) -> String {
    if withdrawn.is_empty() {
        return text.to_string();
    }
    let items = spec_ruling_items(text);
    if !items.iter().any(|item| withdrawn.contains(&item.id)) {
        return text.to_string();
    }
    items
        .into_iter()
        .filter(|item| !withdrawn.contains(&item.id))
        .map(|item| item.text)
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// The lineage projection feeds `work show`, including a
/// successor that is still a consult and has not yet been classified as a campaign.
pub fn spec_ruling_withdrawal_view(
    store: &AlfonsoCoreStore,
    id: &str,
) -> Result<Value, ManagerOpError> {
    let campaign = match store.get_campaign(id).map_err(ManagerOpError::store)? {
        Some(campaign) => Some(campaign),
        None => store
            .get_consult(id)
            .map_err(ManagerOpError::store)?
            .and_then(|consult| refired_from_from_prompt(&consult.prompt_json))
            .map(|source| store.get_campaign(&source))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten(),
    };
    let Some(campaign) = campaign else {
        return Ok(json!([]));
    };
    let mut rows = BTreeMap::new();
    for decision in spec_lineage_decisions_with(
        store,
        &campaign,
        Some(id),
        SpecLineageProjection::Withdrawals,
    )?
    .into_iter()
    .flatten()
    {
        let ids: Vec<String> = serde_json::from_str(&decision.payload_text).map_err(|error| {
            ManagerOpError::corrupt(format!("ruling withdrawal ledger: {error}"))
        })?;
        for id in ids {
            rows.entry(id.clone()).or_insert_with(|| {
                json!({
                    "rulingId": id, "status": "withdrawn", "withdrawnBy": decision.actor,
                    "withdrawnAtMs": decision.created_at_ms, "campaignId": decision.campaign_id,
                })
            });
        }
    }
    Ok(json!(rows.into_values().collect::<Vec<_>>()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecRefireRulings {
    pub body: Option<String>,
    pub counts: SpecChairRulingCounts,
}

/// How much chair authority a refire lineage has recorded. `records` counts
/// ledger rows (owner answers and supplied rulings files); `items` counts the
/// rulings inside them, which is what an operator means by "rulings": one
/// supplied file can hold six.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpecChairRulingCounts {
    pub records: usize,
    pub items: usize,
}

impl SpecChairRulingCounts {
    /// Count ruling items the way the refire assembler identifies them: each
    /// line that opens with a ruling label is one item and an id restated in a
    /// later record is still one ruling; a record with no such label cannot be
    /// split and counts as one item.
    fn of_records(records: &[SpecDecisionRecord]) -> Self {
        Self::of_texts(
            records
                .iter()
                .filter(|d| d.kind != SpecDecisionKind::Override)
                .map(refire_record_ruling_text),
        )
    }

    pub fn of_texts(texts: impl IntoIterator<Item = String>) -> Self {
        let mut ids = BTreeSet::new();
        let mut unnumbered_records = 0usize;
        let mut records = 0usize;
        for text in texts {
            records += 1;
            let record_ids = ruling_text_chunks(&text)
                .into_iter()
                .filter_map(ruling_paragraph_id)
                .collect::<Vec<_>>();
            if record_ids.is_empty() {
                unnumbered_records += 1;
            } else {
                ids.extend(record_ids);
            }
        }
        Self {
            records,
            items: ids.len() + unnumbered_records,
        }
    }
}

pub fn owner_answer_ruling_text(decision: &SpecDecisionRecord) -> String {
    if decision.kind == SpecDecisionKind::OwnerAnswer {
        if let Ok(payload) = serde_json::from_str::<Value>(&decision.payload_text) {
            if let Some(text) = payload.get("ruling_text") {
                return text.as_str().unwrap_or_default().trim().to_string();
            }
            if payload.get("decision").is_some() {
                let Some(answer) = payload.get("answer").and_then(Value::as_str) else {
                    return String::new();
                };
                // Older decisions did not persist the stripped guidance. Rebuild
                // the offered labels so exact option answers stay non-normative.
                let kind = if matches!(
                    payload["decision"].as_str(),
                    Some(
                        "split_campaign"
                            | "mint_over_ceiling"
                            | "refire_with_consolidating_rulings"
                    )
                ) {
                    OwnerLoopAskKind::FoldBudget
                } else {
                    OwnerLoopAskKind::Convergence
                };
                let rounds = payload["rounds"]
                    .as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .unwrap_or(1);
                return owner_loop_answer_guidance(
                    answer,
                    &owner_loop_ask_options(kind, &decision.campaign_id, rounds),
                )
                .unwrap_or_default();
            }
        }
    }
    serde_json::from_str::<Value>(&decision.payload_text)
        .ok()
        .and_then(|payload| {
            payload
                .get("answer")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|answer| !answer.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| decision.payload_text.trim().to_string())
}

fn refire_record_ruling_text(decision: &SpecDecisionRecord) -> String {
    let text = owner_answer_ruling_text(decision);
    if decision.kind == SpecDecisionKind::OwnerAnswer || is_answer_time_ruling_projection(decision)
    {
        return project_owner_labels(decision, &text);
    }
    text
}

pub fn nest_markdown_under_refire_rulings(text: &str) -> String {
    text.lines()
        .map(|line| match markdown_heading_level(line) {
            1 | 2 => format!("##{line}"),
            _ => line.to_string(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Read an id from a ruling heading, such as R7. or C3.
/// Keep R-C and CR-12 readable for decisions already stored in the ledger.
/// A prefix such as "Citation ruling" may introduce an R-number; ordinary
/// prose starting with an R-number is a reference, not replacement authority.
pub fn ruling_paragraph_id(paragraph: &str) -> Option<String> {
    let first_line = paragraph.lines().next()?.trim_start();
    if let Some((id, _)) = projected_ruling_label(first_line) {
        return Some(id.to_string());
    }
    let markdown_heading = first_line.starts_with('#');
    let line = first_line.trim_start_matches(['-', '*', '#']).trim_start();
    let upper = line.to_ascii_uppercase();
    for prefix in ["RULING ", "CHAIR RULING ", "CITATION RULING "] {
        if let Some(tail) = upper.strip_prefix(prefix) {
            let tail = tail.strip_prefix('R').unwrap_or(tail);
            let digits = tail.bytes().take_while(u8::is_ascii_digit).count();
            if digits > 0
                && digits <= 4
                && tail[digits..]
                    .chars()
                    .next()
                    .is_none_or(|c| c.is_whitespace() || matches!(c, ':' | '.' | ')'))
            {
                return Some(format!("R{}", &tail[..digits]));
            }
        }
    }
    let letters = line.bytes().take_while(u8::is_ascii_uppercase).count();
    if (1..=4).contains(&letters) {
        let tail = &line[letters..];
        let digits = tail.bytes().take_while(u8::is_ascii_digit).count();
        if digits > 0
            && digits <= 4
            && tail[digits..].starts_with('.')
            && tail[digits + 1..]
                .chars()
                .next()
                .is_none_or(char::is_whitespace)
        {
            return Some(line[..letters + digits].to_string());
        }
    }
    let head = line.split_whitespace().next()?;
    let id = head.trim_end_matches([':', '.', ')']);
    let (prefix, rest) = if let Some(rest) = id.strip_prefix("CR-") {
        ("CR-", rest)
    } else if let Some(rest) = id.strip_prefix("R-") {
        ("R-", rest)
    } else {
        ("R", id.strip_prefix('R')?)
    };
    let well_formed = !rest.is_empty()
        && rest.len() <= 4
        && rest
            .chars()
            .all(|c| c.is_ascii_digit() || (prefix != "R" && c.is_ascii_uppercase()));
    if !well_formed {
        return None;
    }
    if prefix == "R" && !markdown_heading && !head.ends_with(['.', ':']) {
        // Older headings used an uppercase title instead of punctuation after
        // the id, for example "R7 WAKES: text". A bare reference such as
        // "R14 to R18 are normative" must not replace the recorded R14.
        let title = line[head.len()..]
            .trim_start()
            .split_once(':')
            .map(|(title, _)| title);
        if !title.is_some_and(|title| {
            !title.is_empty()
                && title.bytes().any(|c| c.is_ascii_uppercase())
                && title.chars().all(|c| {
                    c.is_ascii_uppercase()
                        || c.is_ascii_digit()
                        || c.is_whitespace()
                        || matches!(c, '-' | '_')
                })
        }) {
            return None;
        }
    }
    Some(format!("{prefix}{rest}"))
}

/// Split at ruling labels rather than blank paragraphs, keeping each ruling's
/// body lists and continuation paragraphs attached during newest-authority folding.
pub fn ruling_text_chunks(text: &str) -> Vec<&str> {
    let mut starts = vec![0];
    let mut offset = 0;
    let mut fence = None;
    for line in text.split_inclusive('\n') {
        if !ruling_fence_line(line, &mut fence) && offset > 0 && ruling_paragraph_id(line).is_some()
        {
            starts.push(offset);
        }
        offset += line.len();
    }
    starts.push(text.len());
    starts
        .windows(2)
        .map(|pair| text[pair[0]..pair[1]].trim_end())
        .collect()
}

/// Resolve newest-per-ruling authority before suppressing duplicate bodies.
/// A reaffirmed answer must retain its later position, including when an explicit
/// supplied file repeats an older answer after an intervening reversal.
pub fn fold_refire_ruling_sources(sources: Vec<(String, String)>) -> Vec<(String, String)> {
    fold_refire_ruling_records(sources, false)
}

pub(super) fn fold_refire_ruling_records(
    mut sources: Vec<(String, String)>,
    resolve_record_supersessions: bool,
) -> Vec<(String, String)> {
    let body_keys = sources
        .iter()
        .map(|(_, body)| spec_ruling_normalized_prose(&unproject_owner_labels(body)))
        .collect::<Vec<_>>();
    if resolve_record_supersessions {
        set_aside_explicit_supersessions(&mut sources);
    }
    let mut last_owner: BTreeMap<String, usize> = BTreeMap::new();
    for (index, (_, body)) in sources.iter().enumerate() {
        for paragraph in ruling_text_chunks(body) {
            if let Some(id) = ruling_paragraph_id(paragraph) {
                last_owner.insert(id, index);
            }
        }
    }
    for (index, (_, body)) in sources.iter_mut().enumerate() {
        let kept = ruling_text_chunks(body)
            .into_iter()
            .filter(|paragraph| {
                ruling_paragraph_id(paragraph)
                    .map(|id| last_owner.get(&id) == Some(&index))
                    .unwrap_or(true)
            })
            .collect::<Vec<_>>();
        *body = kept.join("\n\n");
    }
    // A refire's section edit replaces an older source's edit for that section,
    // even when the new fence has no ruling label or a different label. Edits
    // within one source retain their order, including intentional multiple appends.
    let mut section_owner = BTreeMap::new();
    for (index, (_, body)) in sources.iter().enumerate() {
        for item in spec_ruling_items(body) {
            if let Ok((edits, _)) = spec_fenced_ruling_parts(&item) {
                // A span edit depends on earlier bodies, so it must not replace
                // the source recorded as owner of the section.
                for edit in edits.into_iter().filter(|edit| {
                    !matches!(edit.operation, SpecSectionEditOperation::ReplaceSpan { .. })
                }) {
                    section_owner.insert(edit.section, index);
                }
            }
        }
    }
    for (index, (_, body)) in sources.iter_mut().enumerate() {
        let items = spec_ruling_items(body);
        if !items.iter().any(|item| {
            spec_fenced_ruling_parts(item).is_ok_and(|(edits, _)| {
                edits.iter().any(|edit| {
                    !matches!(edit.operation, SpecSectionEditOperation::ReplaceSpan { .. })
                        && section_owner.get(&edit.section) != Some(&index)
                })
            })
        }) {
            continue;
        }
        *body = items
            .into_iter()
            .filter_map(|item| {
                let Ok((edits, prose)) = spec_fenced_ruling_parts(&item) else {
                    return Some(item.text);
                };
                if edits.iter().all(|edit| {
                    matches!(edit.operation, SpecSectionEditOperation::ReplaceSpan { .. })
                        || section_owner.get(&edit.section) == Some(&index)
                }) {
                    return Some(item.text);
                }
                let mut kept = edits
                    .into_iter()
                    .filter(|edit| {
                        matches!(edit.operation, SpecSectionEditOperation::ReplaceSpan { .. })
                            || section_owner.get(&edit.section) == Some(&index)
                    })
                    .map(|edit| edit.fence)
                    .collect::<Vec<_>>();
                if !prose.is_empty() {
                    kept.insert(0, prose);
                }
                if kept.is_empty() {
                    return None;
                }
                if ruling_paragraph_id(item.text.lines().next().unwrap_or_default()).is_some() {
                    kept.insert(0, item.text.lines().next().unwrap().to_string());
                }
                Some(kept.join("\n\n"))
            })
            .collect::<Vec<_>>()
            .join("\n\n");
    }
    let mut seen_bodies = BTreeSet::new();
    let mut kept = sources
        .into_iter()
        .zip(body_keys)
        .rev()
        .filter(|((_, body), original)| {
            !body.trim().is_empty() && seen_bodies.insert(original.clone())
        })
        .map(|(source, _)| source)
        .collect::<Vec<_>>();
    kept.reverse();
    kept
}

// Only supplied-file subsections are legacy inputs; recorded owner projections
// must not resurrect superseded ledger decisions.
pub fn legacy_supplied_rulings(document: &SpecDocument) -> Vec<String> {
    let mut sources = Vec::new();
    for (_, section) in document
        .sections
        .iter()
        .filter(|(key, _)| spec_section_key(key) == SPEC_REFIRE_RULINGS_SECTION)
    {
        // Ledger-backed projections are output, never a source to import again.
        if section.starts_with("<!-- spec-refire-ledger-projection:v1 -->") {
            continue;
        }
        let mut body = Vec::new();
        let mut supplied = false;
        for line in section
            .lines()
            .chain(std::iter::once("### supplied chair rulings file"))
        {
            let recorded_wrapper = [
                "### recorded owner answer ",
                "### recorded supplied ruling ",
            ]
            .iter()
            .any(|prefix| {
                line.strip_prefix(prefix)
                    .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            });
            if matches!(
                line.trim(),
                "### supplied chair rulings file" | "### legacy supplied chair rulings file"
            ) || recorded_wrapper
            {
                if supplied && !body.is_empty() {
                    sources.push(body.join("\n").trim().to_string());
                }
                body.clear();
                supplied = matches!(
                    line.trim(),
                    "### supplied chair rulings file" | "### legacy supplied chair rulings file"
                );
            } else if supplied {
                body.push(line);
            }
        }
    }
    sources
        .into_iter()
        .filter(|body| !body.is_empty())
        .collect()
}

/// The ruling text of a refire rulings file, without its front matter. Empty
/// only when the file is nothing but front matter, which is how an owner sets a
/// refire's evidence list without adding a ruling.
pub fn read_spec_ruling_file(path: &str) -> Result<String, ManagerOpError> {
    Ok(read_spec_ruling_file_parts(path)?.body)
}

#[derive(Debug, Clone, Default)]
pub struct SpecRulingFileParts {
    pub body: String,
    evidence: Option<SpecRulingEvidence>,
    pub mint: Option<SpecMintPolicy>,
    pub slice_demand: SliceWorkerDemand,
    pub withdraw: Vec<String>,
    pub read_only: Option<Vec<String>>,
    pub integration_ref: Option<String>,
    pub rounds: Option<i64>,
    pub fence_units: Option<usize>,
}

/// Read a `prompt_file` rulings source with the draft fire's path rules and
/// size limit, then parse it with the rulings file's front matter grammar.
/// The file is read from disk on every refire; nothing is cached.
pub fn read_spec_ruling_prompt_file(
    caller_directory: &str,
    registered_folders: &[String],
    reference: &str,
) -> Result<SpecRulingFileParts, ManagerOpError> {
    let (path, bytes) = read_spec_file_under_caller(caller_directory, registered_folders, reference)
        .map_err(|error| {
            let message = match error {
                SpecCallerFileError::OutsideProject(folders) => {
                    format!("the rulings file must be in one of this project's folders: {folders}")
                }
                SpecCallerFileError::CallerUnavailable(error) => {
                    format!("prompt_file can't be checked: this session's repository folder can't be read ({error}).")
                }
                SpecCallerFileError::Unresolved { joined, error, .. } => format!(
                    "prompt_file {} can't be found or resolved: {error}",
                    joined.display()
                ),
                SpecCallerFileError::Unreadable(error) => {
                    format!("prompt_file can't be read: {error}")
                }
            };
            ManagerOpError::spec_refire_rulings_invalid(message)
        })?;
    enforce_spec_draft_size(&bytes, &spec_direct_fire_section_breakdown(&bytes))?;
    let text = std::str::from_utf8(&bytes).map_err(|error| {
        ManagerOpError::spec_refire_rulings_invalid(format!(
            "prompt_file {} is not UTF-8: {error}",
            path.display()
        ))
    })?;
    parse_spec_ruling_file_parts(text, &path.display().to_string())
}

fn read_spec_ruling_file_under_project(
    caller_directory: &str,
    registered_folders: &[String],
    reference: &str,
) -> Result<SpecRulingFileParts, ManagerOpError> {
    if !Path::new(reference).is_absolute() {
        return Err(ManagerOpError::spec_refire_rulings_invalid(
            "rulings path must be absolute",
        ));
    }
    let (path, bytes) = read_spec_file_under_caller(
        caller_directory,
        registered_folders,
        reference,
    )
    .map_err(|error| {
        let message = match error {
            SpecCallerFileError::OutsideProject(folders) => {
                format!("the rulings file must be in one of this project's folders: {folders}")
            }
            SpecCallerFileError::CallerUnavailable(error)
            | SpecCallerFileError::Unreadable(error)
            | SpecCallerFileError::Unresolved { error, .. } => {
                format!("cannot read rulings file {reference}: {error}")
            }
        };
        ManagerOpError::spec_refire_rulings_invalid(message)
    })?;
    let text = std::str::from_utf8(&bytes).map_err(|error| {
        ManagerOpError::spec_refire_rulings_invalid(format!(
            "cannot read rulings file {reference}: {error}"
        ))
    })?;
    parse_spec_ruling_file_parts(text, &path.display().to_string())
}

/// A refire rulings file's ruling text and the `evidence:` field its front
/// matter declares (`None` when it declares none).
///
/// A refire assembles its draft from the source campaign's fold, so the caller
/// has no draft of its own to put front matter in. The rulings file is the one
/// document the caller writes for a refire, so its front matter is where the
/// refire's evidence list is changed: its entries are added to the inherited
/// list, or replace it when the field says `replace: true`.
/// `read_only:` replaces its inherited list. `integration_ref:` and `rounds:`
/// control the successor fire exactly as they do in inline prompt front matter.
pub fn read_spec_ruling_file_parts(path: &str) -> Result<SpecRulingFileParts, ManagerOpError> {
    let translated = prefrontal_core::stored_path::resolve_stored_path(path);
    let path = translated
        .to_str()
        .ok_or_else(|| ManagerOpError::spec_refire_rulings_invalid("rulings path is not UTF-8"))?;
    if !Path::new(path).is_absolute() {
        return Err(ManagerOpError::spec_refire_rulings_invalid(
            "rulings path must be absolute",
        ));
    }
    let text = std::fs::read_to_string(path).map_err(|error| {
        ManagerOpError::spec_refire_rulings_invalid(format!(
            "cannot read rulings file {path}: {error}"
        ))
    })?;
    parse_spec_ruling_file_parts(&text, path)
}

/// Parse already-read rulings file bytes with the rulings file's front matter
/// grammar, including the same integration and round controls as inline rulings.
pub fn parse_spec_ruling_file_parts(
    text: &str,
    path: &str,
) -> Result<SpecRulingFileParts, ManagerOpError> {
    let mut parts = SpecRulingFileParts::default();
    let body = match split_front_matter(text) {
        None => text,
        Some((front, body)) => {
            let mut violations = front
                .lines()
                .filter(|line| !line.starts_with(' ') && !line.starts_with('\t'))
                .map(str::trim)
                .filter(|line| !line.is_empty() && !line.starts_with('#') && !line.starts_with('-'))
                .filter_map(|line| {
                    let key = line.split_once(':').map_or(line, |(key, _)| key.trim());
                    if matches!(key, "integration_ref" | "rounds" | "fence_units") && !line.contains(':') {
                        return Some(format!("rulings file front matter line {line:?} needs the form `key: value`"));
                    }
                    (!matches!(key, "evidence" | "includes" | "mint" | "withdraw" | "read_only" | "integration_ref" | "rounds" | "fence_units" | "model" | "iq" | "eq")).then(|| {
                        format!("rulings file front matter accepts only evidence, includes, mint, withdraw, read_only, integration_ref, rounds, fence_units, model, iq and eq, got {line:?}")
                    })
                })
                .collect::<Vec<_>>();
            match parse_spec_slice_demand(front) {
                Ok(demand) => parts.slice_demand = demand,
                Err(error) => violations.push(error),
            }
            let evidence = match spec_ruling_front_matter_evidence(front) {
                Ok(evidence) => evidence,
                Err(errors) => {
                    violations.extend(errors);
                    None
                }
            };
            let mut mint = None;
            let mut withdraw = None;
            let mut read_only = None;
            let mut controls_seen = HashSet::new();
            for line in front.lines().filter(|line| !line.starts_with([' ', '\t'])) {
                if let Some((key @ ("integration_ref" | "rounds" | "fence_units"), value)) = line
                    .trim()
                    .split_once(':')
                    .map(|(key, value)| (key.trim(), value.trim()))
                {
                    if !controls_seen.insert(key) {
                        violations.push(format!(
                            "rulings file front matter sets {key} more than once; keep one"
                        ));
                    }
                    if key == "integration_ref" {
                        match parse_spec_ruling_integration_ref(value) {
                            Ok(reference) => parts.integration_ref = Some(reference),
                            Err(error) => violations.push(error),
                        }
                    } else if key == "fence_units" {
                        match prefrontal_core::campaign::spec::parse_spec_fence_units(value) {
                            Ok(units) => parts.fence_units = Some(units),
                            Err(error) => violations.push(error),
                        }
                    } else {
                        match value.parse::<i64>().ok()
                            .filter(|rounds| *rounds <= 9_007_199_254_740_991)
                            .filter(|_| !value.is_empty() && value.chars().all(|c| c.is_ascii_digit())) {
                            Some(rounds) => parts.rounds = Some(rounds),
                            None => violations.push("rounds must be a whole number, 0 or more (0 mints without review rounds)".into()),
                        }
                    }
                }
                if let Some(("read_only", value)) = line
                    .trim()
                    .split_once(':')
                    .map(|(key, value)| (key.trim(), value))
                {
                    if read_only.is_some() {
                        violations.push("duplicate front matter read_only".into());
                    }
                    match parse_read_only_front_matter(value) {
                        Ok(paths) => read_only = Some(paths),
                        Err(error) => violations.push(error),
                    }
                }
                if let Some(("withdraw", value)) = line
                    .trim()
                    .split_once(':')
                    .map(|(key, value)| (key.trim(), value))
                {
                    if withdraw.is_some() {
                        violations.push("duplicate front matter withdraw".into());
                    }
                    match spec_refire_withdraw_ids(value.trim()) {
                        Ok(ids) => withdraw = Some(ids),
                        Err(error) => violations.push(error),
                    }
                }
                if let Some(("mint", value)) = line
                    .trim()
                    .split_once(':')
                    .map(|(key, value)| (key.trim(), value))
                {
                    if mint.is_some() {
                        violations.push("duplicate front matter mint".to_string());
                    }
                    match parse_spec_mint_policy(value.trim().trim_matches(['\'', '"'])) {
                        Ok(policy) => mint = Some(policy),
                        Err(error) => violations.push(error),
                    }
                }
            }
            if !violations.is_empty() {
                return Err(ManagerOpError::spec_refire_rulings_invalid(format!(
                    "rulings file {path}: {}",
                    violations.join("; ")
                )));
            }
            parts.evidence = evidence;
            parts.mint = mint;
            parts.withdraw = withdraw.unwrap_or_default();
            parts.read_only = read_only;
            body.trim_start_matches(['\r', '\n'])
        }
    };
    if body.trim().is_empty()
        && parts.evidence.is_none()
        && parts.mint.is_none()
        && parts.withdraw.is_empty()
        && parts.read_only.is_none()
        && parts.integration_ref.is_none()
        && parts.rounds.is_none()
        && parts.fence_units.is_none()
        && parts.slice_demand.is_empty()
    {
        return Err(ManagerOpError::spec_refire_rulings_invalid(
            "rulings file must not be empty",
        ));
    }
    parts.body = body.trim_end().to_string();
    Ok(parts)
}

pub fn parse_spec_ruling_integration_ref(value: &str) -> Result<String, String> {
    let invalid = || "integration_ref must name a local branch, as a non-empty string".to_string();
    let reference = if value.starts_with('"') {
        serde_json::from_str::<String>(value).map_err(|_| invalid())?
    } else if let Some(rest) = value.strip_prefix('\'') {
        rest.strip_suffix('\'')
            .ok_or_else(invalid)?
            .replace("''", "'")
    } else if value.contains(['[', ']', '{', '}']) {
        return Err(invalid());
    } else {
        value.to_string()
    };
    if reference.trim().is_empty() {
        return Err(invalid());
    }
    Ok(reference)
}

pub fn spec_refire_withdraw_ids(value: &str) -> Result<Vec<String>, String> {
    let list = value
        .strip_prefix('[')
        .and_then(|v| v.strip_suffix(']'))
        .ok_or_else(|| {
            "withdraw must be a flow list of inherited ruling ids: [C1, C3]".to_string()
        })?;
    if list.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut ids = BTreeSet::new();
    for entry in list.split(',') {
        let id = entry.trim().trim_matches(['\'', '"']);
        if id.is_empty()
            || !id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        {
            return Err(format!("invalid withdraw ruling id {entry:?}"));
        }
        ids.insert(id.to_string());
    }
    Ok(ids.into_iter().collect())
}

/// A ruling id may appear once in one refire's rulings file. Repeating an id
/// across refires is the supported way to change a ruling; inside one file it
/// leaves the application no way to tell which text is meant.
pub fn spec_refire_repeated_ruling_id_refusal(items: &[SpecRulingItem]) -> Option<String> {
    let mut seen = BTreeSet::new();
    let repeated = items.iter().find(|item| !seen.insert(item.id.as_str()))?;
    Some(format!(
        "ruling_ambiguity: the rulings file uses ruling id {id} more than once. Give each ruling its own id. To change a ruling an earlier rulings file recorded, send it again under the same id: the new text replaces the recorded text. Numbers in an owner answer never replace anything; to replace one of those, write \"supersedes R<n>\" in the new ruling.",
        id = repeated.id,
    ))
}

/// The refire reply's account of supplied-file ruling ids the ledger already holds:
/// identical text is kept once, and different text supersedes the recorded
/// text. Either way the projection carries one copy of the id. None when the
/// rulings file repeats no recorded id.
pub fn spec_refire_ruling_repeats_line(
    ledger: &[SpecDecisionRecord],
    supplied: &[SpecRulingItem],
) -> Option<String> {
    let mut recorded = BTreeMap::new();
    for decision in ledger.iter().filter(|decision| {
        decision.kind == SpecDecisionKind::SuppliedRuling
            && !is_answer_time_ruling_projection(decision)
    }) {
        for item in spec_ruling_items(&refire_record_ruling_text(decision)) {
            recorded.insert(item.id.clone(), spec_ruling_identity(&item));
        }
    }
    let repeats = supplied
        .iter()
        .filter(|item| item.id != SPEC_UNLABELLED_GUIDANCE_ID)
        .filter_map(|item| {
            recorded.get(&item.id).map(|identity| {
                if *identity == spec_ruling_identity(item) {
                    format!("{} unchanged", item.id)
                } else {
                    format!("{} replaced by the new text", item.id)
                }
            })
        })
        .collect::<Vec<_>>();
    (!repeats.is_empty()).then(|| format!("rulings already recorded: {}.", repeats.join("; ")))
}

fn spec_refire_rulings_for_launch(
    owner_answers: &[SpecDecisionRecord],
    source_id: &str,
    current_supplies: &[(i64, i64)],
) -> Result<SpecRefireRulings, ManagerOpError> {
    if current_supplies.is_empty() {
        return spec_refire_rulings(None, owner_answers);
    }
    let mut scoped = owner_answers.to_vec();
    for decision in &mut scoped {
        let supplied_now = decision.campaign_id == source_id
            && current_supplies.contains(&(decision.round_index, decision.seq));
        if !supplied_now {
            strip_inherited_refire_guidance(decision);
        }
    }
    spec_refire_rulings(None, &scoped)
}

pub fn spec_refire_rulings(
    rulings_path: Option<&str>,
    owner_answers: &[SpecDecisionRecord],
) -> Result<SpecRefireRulings, ManagerOpError> {
    let mut sources = owner_answers
        .iter()
        .filter(|d| d.kind != SpecDecisionKind::Override)
        .enumerate()
        .map(|(index, decision)| {
            (
                format!(
                    "### recorded {} {}\n\nCampaign `{}`, round {}, decision sequence {} (source: {}):",
                    if decision.kind == SpecDecisionKind::SuppliedRuling { "supplied ruling" } else { "owner answer" },
                    index + 1,
                    decision.campaign_id,
                    decision.round_index,
                    decision.seq,
                    decision.trigger.as_deref().unwrap_or("owner decision"),
                ),
                nest_markdown_under_refire_rulings(&refire_record_ruling_text(decision)),
            )
        })
        .collect::<Vec<_>>();
    let withdrawn = resolve_recorded_withdrawals(owner_answers, &sources)?;
    if let Some(rulings) = rulings_path
        .map(read_spec_ruling_file)
        .transpose()?
        .filter(|rulings| !rulings.trim().is_empty())
    {
        // File rulings are appended after recorded answers so the explicitly
        // supplied file is the newest authority when the two sources conflict.
        sources.push((
            "### supplied chair rulings file".to_string(),
            nest_markdown_under_refire_rulings(rulings.trim_end()),
        ));
    }
    let mut sources = fold_refire_ruling_records(sources, true);
    if !withdrawn.is_empty() {
        for (_, body) in &mut sources {
            *body = spec_active_ruling_text(body, &withdrawn);
        }
    }
    let sources = sources
        .into_iter()
        .filter(|(_, body)| !body.trim().is_empty())
        .map(|(heading, body)| format!("{heading}\n\n{body}"))
        .collect::<Vec<_>>();
    Ok(SpecRefireRulings {
        body: (!sources.is_empty()).then(|| {
            let projection = sources.join("\n\n");
            if rulings_path.is_none() && !owner_answers.is_empty() {
                format!("<!-- spec-refire-ledger-projection:v1 -->\n\n{projection}")
            } else {
                projection
            }
        }),
        counts: SpecChairRulingCounts::of_records(owner_answers),
    })
}

pub fn spec_mint_only_owner_decision(decision: &SpecDecisionRecord) -> bool {
    if decision.kind != SpecDecisionKind::OwnerAnswer {
        return false;
    }
    let payload_decision = serde_json::from_str::<Value>(&decision.payload_text)
        .ok()
        .and_then(|payload| {
            payload
                .get("decision")
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
    matches!(
        (decision.verdict, payload_decision.as_deref()),
        (
            Some(SpecDecisionVerdict::FoldAndMint),
            Some("fold_and_mint")
        ) | (Some(SpecDecisionVerdict::Escalate), Some("park"))
    )
}

pub fn spec_refire_source_is_eligible(
    phase: CampaignPhase,
    owner_parked: bool,
    mode: SpecRefireMode,
    has_pending_attempts: bool,
) -> bool {
    !has_pending_attempts
        && phase != CampaignPhase::Superseded
        && (owner_parked
            || phase == CampaignPhase::Failed
            || (mode == SpecRefireMode::MintOnly && phase == CampaignPhase::Done))
}

pub const SPEC_AGGREGATOR_REPLY_FIELD_LIST_BEGIN: &str = "BEGIN SPEC AGGREGATOR REPLY FIELD LIST";
pub const SPEC_AGGREGATOR_REPLY_FIELD_LIST_END: &str = "END SPEC AGGREGATOR REPLY FIELD LIST";

/// Folded sections do not carry front matter. Every plan-producing leg must see
/// the durable campaign pin and preserve the owner's slice boundaries rather
/// than resolve fence overlaps by turning independently reviewable slices into commits.
pub fn spec_slice_plan_execution_and_composition_prompt(
    integration_ref: Option<&str>,
    fence_units: usize,
    read_only: &[String],
) -> String {
    let read_only = if read_only.is_empty() {
        String::new()
    } else {
        format!(
            "\nThe owner marked these paths read-only: {}. No file_fence entry may name one, lie inside one, or be a folder that contains one: a fence such as crates/example/ is refused as a whole when a read-only file lies in it. Fence the folders and files beside it instead. If a slice can't be built without changing a read-only path, report that as a blocking finding; only the owner can take a path off this list.",
            read_only.join(", ")
        )
    };
    let execution = match integration_ref.map(str::trim).filter(|reference| !reference.is_empty()) {
        Some(reference) => format!(
            "This campaign executes on integration_ref {reference}. This is the authoritative campaign pin even when the folded document omits integration_ref. Repeated fence strings are valid when every owning slice is transitively ordered by explicit dependencies on earlier slices. Such a chain needs no shared_serialized_paths declaration. Alternatively, list repeated fence strings verbatim in shared_serialized_paths; mint adds their launch dependencies. Each successor starts from the integration ref after its predecessors land."
        ),
        None => "This campaign has no integration_ref. Neither explicit dependencies nor shared_serialized_paths can admit repeated fences without that pin. Keep the required slice composition; if disjoint fences cannot satisfy it, report the missing integration_ref as a blocker instead of collapsing the plan.".to_string(),
    };
    format!(
        "CAMPAIGN SLICE PLAN EXECUTION AND COMPOSITION\n{execution}\nEach slice's file fence may span at most {fence_units} crates, packages or top-level trees.{read_only}\nChair rulings and constraints specifying slice composition, allowed item groupings, or delivery order bind the machine slice_plan. A ruling or constraint that requires parts to land in one slice is never split, not even to meet the acceptance-criteria cap; if that slice stays over the cap after merging duplicate criteria, keep it whole so the owner decides. Preserve those scope boundaries and encode the required order in dependencies. slice_hints bound scope per slice, not the required slice count: split a hinted scope into smaller slices when the acceptance-criteria cap requires it, retaining dependencies and without combining separately required scopes. Do not merge separately required slices to avoid an overlap refusal, and do not substitute separate commits inside one slice for separate slices. If the requirements cannot be satisfied, name the conflict as a blocker rather than silently changing composition."
    )
}

/// The evidence list a refire inherits from its source: the list the source's
/// fired draft declared, read from the draft bytes frozen at its fire. A source
/// recorded before draft snapshots existed falls back to the root draft file.
pub fn spec_refire_inherited_includes(
    snapshot: Option<&SpecDraftSnapshot>,
    root_campaign: &CampaignRecord,
) -> Vec<String> {
    let Some(snapshot) = snapshot else {
        return root_draft_declared_includes(root_campaign);
    };
    std::str::from_utf8(&snapshot.draft_bytes)
        .ok()
        .and_then(split_front_matter)
        .and_then(|(front, _)| spec_front_matter_evidence_includes(front).ok().flatten())
        .unwrap_or_default()
}

/// The inherited evidence list with a rulings file's entries added after it. An
/// entry already on the list (by its normalized spelling) is not repeated.
fn spec_refire_added_includes(inherited: &[String], added: Vec<String>) -> Vec<String> {
    let mut includes = inherited.to_vec();
    for entry in added {
        if !includes.contains(&entry) {
            includes.push(entry);
        }
    }
    includes
}

/// Where a refire's evidence list came from.
pub enum SpecRefireEvidenceSource {
    /// Inherited from the evidence list the source campaign's fired draft declared.
    SourceDraft(String),
    /// The source campaign's inherited list with the entries of rulings front
    /// matter (any of the three front matter sources below) added to it.
    SourceDraftPlus {
        source_id: String,
        front_matter: Box<SpecRefireEvidenceSource>,
    },
    /// Set by the front matter of the rulings file supplied with the refire.
    RulingsFrontMatter(String),
    PromptFileFrontMatter(String),
    InlineFrontMatter,
}

impl SpecRefireEvidenceSource {
    pub(super) fn describe(&self) -> String {
        match self {
            Self::SourceDraft(source_id) => format!("the source campaign's draft ({source_id})"),
            // The consult detail's source for a list inherited and then added to.
            Self::SourceDraftPlus {
                source_id,
                front_matter,
            } => format!(
                "the source campaign's draft ({source_id}) plus {}",
                front_matter.describe()
            ),
            Self::RulingsFrontMatter(path) => format!("rulings front matter ({path})"),
            Self::PromptFileFrontMatter(path) => format!("prompt_file front matter ({path})"),
            Self::InlineFrontMatter => "prompt front matter".to_string(),
        }
    }
}

fn spec_refire_evidence_line(
    entries: &[String],
    previous: &[String],
    source: &SpecRefireEvidenceSource,
    records: &[EvidenceIncludeRecord],
    repo_root: &Path,
    fresh: &[&EvidenceIncludeRecord],
    kept: &[&EvidenceIncludeRecord],
) -> String {
    const ENTRY_LIMIT: usize = 20;

    let provenance = match source {
        SpecRefireEvidenceSource::SourceDraft(id) => format!("inherited from {id}"),
        // Front matter without `replace: true` adds its entries to the inherited list.
        SpecRefireEvidenceSource::SourceDraftPlus {
            source_id,
            front_matter,
        } => format!(
            "inherited from {source_id} plus {}",
            front_matter.describe()
        ),
        // Front matter with `replace: true`.
        _ => format!("replacement from {}", source.describe()),
    };
    let added = entries.iter().filter(|entry| !previous.contains(entry));
    let removed = previous.iter().filter(|entry| !entries.contains(entry));
    let unchanged = entries.iter().filter(|entry| previous.contains(entry));
    let frozen_count = declared_frozen_records(records).count();
    // Files that the draft or a ruling names in its text are attached beside the list.
    let named = match fresh.len() + kept.len() - frozen_count {
        0 => String::new(),
        count => format!(", and {count} more named in the text"),
    };
    let mut line = format!(
        "evidence: {provenance} ({} evidence.include entries; {frozen_count} files{named}); compared with the source campaign: {} added, {} removed\nread fresh: {}; kept at frozen bytes: {}",
        entries.len(),
        added.clone().count(),
        removed.clone().count(),
        spec_refire_file_preview(fresh),
        spec_refire_file_preview(kept),
    );

    // Show changed entries first so unchanged entries cannot fill the preview.
    let entry_rows = added
        .map(|entry| (entry, "+", true))
        .chain(removed.map(|entry| (entry, "-", false)))
        .chain(unchanged.map(|entry| (entry, "", true)));
    let entry_count = entry_rows.clone().count();
    if entry_count != 0 {
        let preview = entry_rows
            .take(ENTRY_LIMIT)
            .map(|(entry, marker, effective)| {
                if effective {
                    let count = spec_refire_entry_file_count(entry, repo_root, records);
                    format!("{marker}{entry} ({count} files)")
                } else {
                    format!("{marker}{entry}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        line.push_str(&format!(
            "\ninclude entries (+ added, - removed): {preview}"
        ));
        append_refire_preview_omission(&mut line, entry_count, ENTRY_LIMIT);
    }
    line
}

fn declared_frozen_records(
    records: &[EvidenceIncludeRecord],
) -> impl Iterator<Item = &EvidenceIncludeRecord> + Clone {
    records
        .iter()
        .filter(|record| !record.prompt_named && record.is_frozen())
}

fn spec_refire_entry_file_count(
    entry: &str,
    repo_root: &Path,
    records: &[EvidenceIncludeRecord],
) -> usize {
    let count = |spelling: &str, directory_allowed| {
        let requested = match spelling
            .strip_prefix("~/")
            .and_then(|rest| prefrontal_base::user_home().map(|home| home.join(rest)))
        {
            Some(path) => path,
            None => repo_root.join(spelling),
        };
        let resolved = requested.canonicalize().ok();
        declared_frozen_records(records)
            .filter(|record| {
                let path = match &record.foreign {
                    Some(source) => PathBuf::from(&source.original_path),
                    None => repo_root.join(&record.path),
                };
                let covers = |target: &Path| {
                    prefrontal_process::paths_equal(&path, target)
                        || (directory_allowed
                            && prefrontal_process::path_starts_with(&path, target))
                };
                covers(&requested) || resolved.as_deref().is_some_and(covers)
            })
            .count()
    };
    // Several range entries can refer to one frozen file. Count that file for
    // each entry, without requiring any one range to cover the whole excerpt.
    if let Some((base, _)) = crate::consult::runtime::evidence_range_suffix(entry) {
        let ranged = count(base, false);
        if ranged != 0 {
            return ranged;
        }
    }
    count(entry, true)
}

fn spec_refire_file_preview(records: &[&EvidenceIncludeRecord]) -> String {
    const FILE_LIMIT: usize = 10;
    let mut preview = records.len().to_string();
    if !records.is_empty() {
        let paths = records
            .iter()
            .take(FILE_LIMIT)
            .map(|record| record.path.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        preview.push_str(&format!(" ({paths}"));
        append_refire_preview_omission(&mut preview, records.len(), FILE_LIMIT);
        preview.push(')');
    }
    preview
}

fn append_refire_preview_omission(preview: &mut String, count: usize, limit: usize) {
    if count > limit {
        preview.push_str(&format!(", and {} more", count - limit));
    }
}

#[test]
fn spec_refire_evidence_receipt_caps_entries_without_hiding_small_diffs() {
    let unchanged = (1..=21)
        .map(|i| format!("entry-{i:02}"))
        .collect::<Vec<_>>();
    let mut previous = unchanged.clone();
    previous.push("old-entry".into());
    let mut entries = unchanged;
    entries.push("new-entry".into());
    let summary = spec_refire_evidence_line(
        &entries,
        &previous,
        &SpecRefireEvidenceSource::InlineFrontMatter,
        &[],
        Path::new("."),
        &[],
        &[],
    );
    assert!(summary.contains("replacement from prompt front matter (22 evidence.include entries; 0 files); compared with the source campaign: 1 added, 1 removed"), "{summary}");
    assert!(
        summary.contains("+new-entry (0 files), -old-entry"),
        "{summary}"
    );
    assert!(
        summary.ends_with("entry-18 (0 files), and 3 more"),
        "{summary}"
    );
    assert!(!summary.contains("entry-19"), "{summary}");
}

/// Rulings front matter adds its evidence entries to the inherited list unless
/// it says `replace: true`; a draft's front matter still has no `replace:`.
#[test]
fn spec_refire_rulings_evidence_adds_by_default_and_replaces_on_request() {
    let evidence = |front: &str| {
        parse_spec_ruling_file_parts(&format!("---\n{front}\n---\nR1 Rule.\n"), "rulings.md")
            .map(|parts| parts.evidence)
    };
    let added = |include: &[&str]| SpecRulingEvidence {
        include: include.iter().map(|entry| entry.to_string()).collect(),
        replace: false,
    };
    let replacing = |include: &[&str]| SpecRulingEvidence {
        replace: true,
        ..added(include)
    };
    for (front, expected) in [
        (
            "evidence: { include: [a.md, docs/] }",
            added(&["a.md", "docs/"]),
        ),
        ("includes: [a.md]", added(&["a.md"])),
        ("evidence: { include: [] }", added(&[])),
        (
            "evidence: { replace: false, include: [a.md] }",
            added(&["a.md"]),
        ),
        (
            "evidence: { replace: true, include: [a.md, b.md] }",
            replacing(&["a.md", "b.md"]),
        ),
        (
            "evidence: { include: [a.md], replace: true }",
            replacing(&["a.md"]),
        ),
        ("evidence: { replace: true, include: [] }", replacing(&[])),
        (
            "evidence:\n  replace: true\n  include:\n    - a.md",
            replacing(&["a.md"]),
        ),
        (
            "evidence:\n  include:\n    - a.md\n  replace: true",
            replacing(&["a.md"]),
        ),
        ("evidence:\n  replace: true\n  include: []", replacing(&[])),
    ] {
        assert_eq!(evidence(front).unwrap(), Some(expected), "{front}");
    }

    for (front, refusal) in [
        (
            "evidence: { replace: yes, include: [a.md] }",
            "evidence.replace must be true or false, got \"yes\"",
        ),
        (
            "evidence: { replace: \"true\", include: [a.md] }",
            "evidence.replace must be true or false",
        ),
        (
            "evidence:\n  replace: 1\n  include: [a.md]",
            "evidence.replace must be true or false, got \"1\"",
        ),
        (
            "evidence: { replace: true }",
            "evidence.replace: true needs an include list",
        ),
        (
            "evidence: { replace: true, replace: false, include: [] }",
            "sets replace more than once",
        ),
        (
            "evidence: { include: [a.md], keep: true }",
            "accepts only include and replace",
        ),
    ] {
        let error = evidence(front).unwrap_err();
        assert_eq!(error.code, "spec_refire_rulings_invalid", "{front}");
        assert!(
            error.message.contains(refusal),
            "{front}: {}",
            error.message
        );
    }

    // A draft is the source of truth for its own list, so it has no `replace:`.
    assert!(
        spec_front_matter_evidence_includes("evidence: { replace: true, include: [a.md] }")
            .is_err()
    );
    assert!(
        spec_front_matter_evidence_includes("evidence:\n  replace: true\n  include: [a.md]")
            .is_err()
    );
}

#[test]
fn spec_refire_added_includes_keep_inherited_order_and_collapse_duplicates() {
    let inherited = vec!["design.md".to_string(), "fixtures/".to_string()];
    assert_eq!(
        spec_refire_added_includes(
            &inherited,
            vec!["fixtures/".into(), "rulings.md".into(), "rulings.md".into()]
        ),
        vec!["design.md", "fixtures/", "rulings.md"]
    );
    let summary = spec_refire_evidence_line(
        &spec_refire_added_includes(&inherited, vec!["rulings.md".into()]),
        &inherited,
        &SpecRefireEvidenceSource::SourceDraftPlus {
            source_id: "ct_source".into(),
            front_matter: Box::new(SpecRefireEvidenceSource::RulingsFrontMatter("/r.md".into())),
        },
        &[],
        Path::new("."),
        &[],
        &[],
    );
    assert!(summary.starts_with("evidence: inherited from ct_source plus rulings front matter (/r.md) (3 evidence.include entries; 0 files); compared with the source campaign: 1 added, 0 removed"), "{summary}");
    assert!(
        summary.contains("+rulings.md (0 files), design.md (0 files), fixtures/ (0 files)"),
        "{summary}"
    );
}

pub fn parse_validation_only(value: &str) -> Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        other => Err(format!(
            "validation_only must be true or false, got {other}"
        )),
    }
}

/// A spec draft is an explicit caller request even when an older client did not
/// send `requestedKind`. Keep the compatibility arm so an unavailable classifier
/// cannot rewrite old work(action="spec") calls into verdict consults.
pub fn caller_requested_spec(consult: &ConsultRecord) -> bool {
    serde_json::from_str::<Value>(&consult.prompt_json)
        .ok()
        .and_then(|prompt| {
            prompt
                .get("requestedKind")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .is_some_and(|kind| kind == "spec")
        || draft_reference_from_prompt(&consult.prompt_json).is_some()
}

/// A root directory is not a named-file request. The draft path and explicit path
/// lists are, so zero gathered units for either must stop before a panel can emit a
/// verdict-shaped artifact about files it never received.
pub fn caller_named_specific_files(consult: &ConsultRecord) -> bool {
    if caller_requested_spec(consult) {
        return true;
    }
    serde_json::from_str::<Value>(&consult.resolved_scope_json)
        .ok()
        .is_some_and(|scope| {
            ["paths", "files"].into_iter().any(|key| {
                scope
                    .get(key)
                    .and_then(Value::as_array)
                    .is_some_and(|paths| {
                        paths
                            .iter()
                            .any(|path| path.as_str().is_some_and(|path| !path.is_empty()))
                    })
            })
        })
}

pub fn draft_reference_from_prompt(prompt_json: &str) -> Option<String> {
    if let Ok(envelope) = serde_json::from_str::<Value>(prompt_json) {
        if let Some(reference) = envelope.get("draft").and_then(Value::as_str) {
            let reference = reference.trim();
            return (!reference.is_empty()).then(|| reference.to_string());
        }
    }
    let prose = consult_request_prose(prompt_json);
    let lower = prose.to_ascii_lowercase();
    let start = lower.find("draft:")? + "draft:".len();
    // The value is a filesystem path, not a prose token: truncating at a space
    // can silently select a different existing file with the same prefix.
    let reference = prose[start..].trim().to_string();
    (!reference.is_empty()).then_some(reference)
}

/// Extract lineage metadata from the request envelope after assembly and before
/// classification promotes the consult into the durable spec campaign record.
pub fn refired_from_from_prompt(prompt_json: &str) -> Option<String> {
    prompt_lineage_id(prompt_json, "refiredFrom")
}

pub fn evidence_reused_from_prompt(prompt_json: &str) -> Option<String> {
    prompt_lineage_id(prompt_json, "evidenceReusedFrom")
}

pub fn spec_refire_mode_from_prompt(prompt_json: &str) -> SpecRefireMode {
    serde_json::from_str::<Value>(prompt_json)
        .ok()
        .and_then(|prompt| prompt.get("specRefireMode").cloned())
        .and_then(|mode| serde_json::from_value(mode).ok())
        .unwrap_or_default()
}

pub fn spec_is_mint_only_refire(consult: &ConsultRecord) -> bool {
    spec_refire_mode_from_prompt(&consult.prompt_json) == SpecRefireMode::MintOnly
        && refired_from_from_prompt(&consult.prompt_json).is_some()
}

/// Whether a promoted refire copies its source campaign's evidence package. A
/// refire that runs panel rounds must not review with evidence gathered before its
/// chair rulings existed, so it gathers again (at the source's pinned commit, with
/// the source's frozen includes); a mint-only refire runs no round and keeps the
/// source's package.
pub fn spec_refire_copies_source_evidence(consult: &ConsultRecord) -> bool {
    spec_is_mint_only_refire(consult)
}

pub fn prompt_lineage_id(prompt_json: &str, key: &str) -> Option<String> {
    serde_json::from_str::<Value>(prompt_json)
        .ok()
        .and_then(|prompt| {
            prompt
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_string)
        })
}

pub struct SpecRefireDraft {
    pub directory: PathBuf,
    pub stem: String,
    pub lineage_depth: usize,
    pub body: String,
}

impl SpecRefireDraft {
    fn planned_path(&self) -> Result<PathBuf, ManagerOpError> {
        for ordinal in self.lineage_depth.. {
            let path = self
                .directory
                .join(format!("{}-refire-{ordinal}.md", self.stem));
            match std::fs::read(&path) {
                Ok(existing) if existing == self.body.as_bytes() => return Ok(path),
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(path),
                Err(error) => {
                    return Err(ManagerOpError::invalid(format!(
                        "cannot inspect spec refire draft {}: {error}",
                        path.display()
                    )));
                }
            }
        }
        unreachable!("unbounded refire draft ordinal range must yield a filename")
    }

    pub fn write_at(&self, path: &Path) -> Result<String, ManagerOpError> {
        if let Ok(existing) = std::fs::read(path) {
            if existing == self.body.as_bytes() {
                return Ok(path.to_string_lossy().into_owned());
            }
            return Err(ManagerOpError::invalid(format!(
                "spec refire draft path {} was occupied by different bytes",
                path.display()
            )));
        }
        if let Err(error) = std::fs::create_dir_all(&self.directory) {
            return Err(ManagerOpError::invalid(format!(
                "cannot create spec refire draft directory {}: {error}",
                self.directory.display()
            )));
        }
        // Publish complete bytes atomically without replacing an owner's file.
        // Concurrent completers must never mistake a half-written draft for drift.
        let temporary = self
            .directory
            .join(format!(".spec-fire-{}.tmp", mint_uuid_like()));
        let result = (|| {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)?;
            std::io::Write::write_all(&mut file, self.body.as_bytes())?;
            prefrontal_core::write_ledger::credit(
                prefrontal_core::write_ledger::Domain::Artifacts,
                "",
                self.body.len() as u64,
                self.body.len() as u64,
            );
            file.sync_all()?;
            match std::fs::hard_link(&temporary, path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    if std::fs::read(path)? == self.body.as_bytes() {
                        Ok(())
                    } else {
                        Err(std::io::Error::new(
                            std::io::ErrorKind::AlreadyExists,
                            "draft path occupied by different bytes",
                        ))
                    }
                }
                Err(error) => Err(error),
            }
        })();
        let _ = std::fs::remove_file(&temporary);
        result.map_err(|error| {
            ManagerOpError::invalid(format!(
                "cannot publish spec refire draft {}: {error}",
                path.display()
            ))
        })?;
        Ok(path.to_string_lossy().into_owned())
    }
}

/// Directory, relative to the caller repository root, where a minted campaign's
/// reviewed spec is published for its slice workers. It sits under
/// `.cortexkit/prefrontal`, which is hydrated into every task worktree, so a slice
/// brief can name the file by its repository-relative path.
pub const SPEC_FOLDED_SPEC_DIRECTORY: &str = ".cortexkit/prefrontal/specs";

pub fn spec_refire_source_document(
    source: &CampaignRecord,
) -> Result<SpecDocument, ManagerOpError> {
    // The failure report renders campaign.spec_document_json as its folded document,
    // including round-zero terminals that have no spec_round row. Refire must consume
    // that exact source or the report and assembler make contradictory claims.
    let document =
        serde_json::from_str::<SpecDocument>(&source.spec_document_json).map_err(|error| {
            ManagerOpError::corrupt(format!(
                "spec refire source {} folded spec document is invalid: {error}",
                source.campaign_id
            ))
        })?;
    if document.sections.is_empty() {
        return Err(ManagerOpError {
            code: "spec_refire_requires_folded_spec",
            message: format!(
                "campaign {} has no folded spec document (zero sections); refire cannot assemble or mint it. Write or repair a structured draft, then call work(action=\"spec\", draft=\"<absolute path to the draft>\") to review and fold it; do not pass this campaign as id",
                source.campaign_id,
            ),
        });
    }
    Ok(document)
}

/// Keep the bytes between known section headings, including line endings and blank
/// lines. The normal draft parser validates shape with the same splitter and known
/// source sections; the byte spans preserve these bodies across Markdown assembly.
pub fn spec_refire_edited_sections(
    caller_directory: &str,
    registered_folders: &[String],
    path: &str,
    source: &SpecDocument,
) -> Result<(BTreeMap<String, String>, SliceWorkerDemand), ManagerOpError> {
    if !Path::new(path).is_absolute() {
        return Err(ManagerOpError::draft_invalid(
            "edited refire draft must be an absolute path",
        ));
    }
    let known_sections = spec_draft_known_section_names(source.sections.keys().map(String::as_str));
    let (path, bytes) = read_spec_draft_under_caller(caller_directory, registered_folders, path)
        .map_err(ManagerOpError::draft_invalid)?;
    let draft = validate_spec_draft_snapshot_for_fire_with_known_sections(
        path,
        bytes.clone(),
        None,
        true,
        &known_sections,
    )?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|error| ManagerOpError::draft_invalid(error.to_string()))?;
    let body = split_front_matter(text).map_or(text, |(_, body)| body);
    let mut sections = BTreeMap::new();
    for span in super::draft_validation::split_spec_draft_section_spans(body, &known_sections) {
        let Some(name) = span.name else {
            // Shape validation has already refused content under an unnamed heading.
            continue;
        };
        if sections
            .insert(name.clone(), body[span.start..span.end].to_string())
            .is_some()
        {
            return Err(ManagerOpError::draft_invalid(format!(
                "edited draft repeats section {name}"
            )));
        }
    }
    sections.retain(|key, _| spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION);
    let missing = source
        .sections
        .keys()
        .filter(|key| {
            spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION && !sections.contains_key(*key)
        })
        .cloned()
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Err(ManagerOpError {
            code: "spec_refire_draft_sections_missing",
            message: format!(
                "edited refire draft is missing sections: {}",
                missing.join(", ")
            ),
        });
    }
    Ok((sections, draft.slice_demand))
}

pub fn ensure_spec_refire_required_sections(document: &mut SpecDocument) {
    let missing_required = missing_spec_draft_sections(document.sections.keys()).0;
    for section in missing_required {
        // This is intentionally provenance-only: chair rulings carry any residual finding, while
        // the stub keeps the assembler's output admissible without rewriting accepted content.
        document
            .sections
            .insert(section, SPEC_REFIRE_MISSING_SECTION_STUB.to_string());
    }
}

pub fn assemble_spec_refire_draft(
    caller_directory: &str,
    root_campaign: &CampaignRecord,
    source_id: &str,
    lineage_depth: usize,
    rounds_cap: i64,
    document: &SpecDocument,
    rulings: Option<&str>,
    validation_only: bool,
    integration_ref: Option<&str>,
    campaign_root: Option<&str>,
    evidence_includes: &[String],
    slice_demand: &SliceWorkerDemand,
) -> Result<SpecRefireDraft, ManagerOpError> {
    let caller = std::fs::canonicalize(caller_directory).map_err(|error| {
        ManagerOpError::invalid(format!(
            "spec refire caller directory is unavailable: {error}"
        ))
    })?;
    let source_path = root_campaign.spec_draft_path.as_deref().ok_or_else(|| {
        ManagerOpError::corrupt(format!(
            "spec refire root {} has no draft path",
            root_campaign.campaign_id
        ))
    })?;
    let stem = Path::new(source_path)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .filter(|stem| !stem.is_empty())
        .ok_or_else(|| {
            ManagerOpError::corrupt(format!(
                "spec refire root {} has an unusable draft filename",
                root_campaign.campaign_id
            ))
        })?;
    let escaped_title = stem.replace('\\', "\\\\").replace('"', "\\\"");
    // Carry the campaign's integration_ref across refires: shared-serialized
    // slice plans are only admissible under serialized integration-ref execution,
    // and dropping the ref here would make every refire of such a campaign
    // unmintable (the assembly is the only author of refire front matter).
    // The caller decides which ref that is - the predecessor row's value, or an
    // explicit one supplied with the refire - because only the caller can see
    // whether the recorded branch still exists.
    let integration_ref_line = integration_ref
        .map(str::trim)
        .filter(|reference| !reference.is_empty())
        .map(|reference| {
            let escaped = reference.replace('\\', "\\\\").replace('"', "\\\"");
            format!("integration_ref: \"{escaped}\"\n")
        })
        .unwrap_or_default();
    // A source campaign that ran in a root its draft named passes that root on,
    // so the refire's slices are cut from the same repository.
    let root_line = campaign_root
        .map(str::trim)
        .filter(|root| !root.is_empty())
        .map(|root| {
            let escaped = root.replace('\\', "\\\\").replace('"', "\\\"");
            format!("root: \"{escaped}\"\n")
        })
        .unwrap_or_default();
    let append_only_files_line = if document.append_only_files.is_empty() {
        String::new()
    } else {
        let paths = document
            .append_only_files
            .iter()
            .map(|path| format!("\"{path}\""))
            .collect::<Vec<_>>()
            .join(", ");
        format!("append_only_files: [{paths}]\n")
    };
    // Read-only context travels with the fold so every refire keeps the same
    // paths out of slice fences and out of the citation guard's fence claims.
    let read_only_line = if document.read_only.is_empty() {
        String::new()
    } else {
        let paths = document
            .read_only
            .iter()
            .map(|path| format!("\"{path}\""))
            .collect::<Vec<_>>()
            .join(", ");
        format!("read_only: [{paths}]\n")
    };
    let fence_units_line = document
        .fence_units
        .map(|units| format!("fence_units: {units}\n"))
        .unwrap_or_default();
    // This reserved section is a projection of the current ruling ledger, not
    // owner-authored source. Keep all other sections, including supplied prose.
    // Older drafts held file rulings only in this projection. Preserve that source
    // beneath current ledger authority; the runtime also imports it durably before assembly.
    let mut sources = legacy_supplied_rulings(document)
        .into_iter()
        .map(|body| ("### legacy supplied chair rulings file".to_string(), body))
        .collect::<Vec<_>>();
    if let Some(body) = rulings {
        sources.push((String::new(), body.to_string()));
    }
    let folded = fold_refire_ruling_sources(sources)
        .into_iter()
        .map(|(heading, body)| format!("{heading}\n\n{body}"))
        .collect::<Vec<_>>()
        .join("\n\n");
    let rulings = (!folded.trim().is_empty()).then_some(folded.as_str());
    let mut document = document.clone();
    document
        .sections
        .retain(|key, _| spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION);
    // A validation-only lineage stays rounds-only through every full refire, so
    // the owner can re-run rounds under new rulings and still release the mint
    // separately with mode=mint_only; that mode never carries the flag, or it
    // could not mint. The flag is read from the ROOT draft file at assembly
    // time, which is how an owner sets it on a lineage that did not start with it.
    let validation_only_line = if validation_only {
        "validation_only: true\n"
    } else {
        ""
    };
    // The evidence list the caller chose for this refire (inherited from the
    // source, with any rulings front matter entries added, or replaced by that
    // front matter). Written into the draft so the fire freezes it exactly as
    // it freezes a hand-written draft's.
    let include_lines = if evidence_includes.is_empty() {
        String::new()
    } else {
        let paths = evidence_includes
            .iter()
            .map(|path| {
                format!(
                    "    - \"{}\"\n",
                    path.replace('\\', "\\\\").replace('"', "\\\"")
                )
            })
            .collect::<String>();
        format!("evidence:\n  include:\n{paths}")
    };
    let mut demand_lines = String::new();
    if let Some(model) = &slice_demand.model {
        demand_lines.push_str(&format!("model: {}\n", json!(model)));
    }
    for (field, value) in [("iq", slice_demand.iq), ("eq", slice_demand.eq)] {
        if let Some(value) = value {
            demand_lines.push_str(&format!("{field}: {value}\n"));
        }
    }
    let mut body = format!(
        "---\ntitle: \"{escaped_title} refire {lineage_depth}\"\nstatus: draft\nrounds_cap: {rounds_cap}\nmint: {}\nrefired_from: \"{source_id}\"\n{integration_ref_line}{root_line}{append_only_files_line}{read_only_line}{fence_units_line}{validation_only_line}{include_lines}{demand_lines}---\n\n{}\n",
        document.mint.token(),
        render_spec_fold_text(&document)
    );
    if let Some(rulings) = rulings {
        body.push_str("\n## chair rulings (refire)\n\n");
        body.push_str(
            "The following chair rulings are normative and override conflicting earlier text.\n\n",
        );
        body.push_str(rulings.trim_end());
        body.push('\n');
    }
    Ok(SpecRefireDraft {
        directory: caller.join(".cortexkit/prefrontal/drafts"),
        stem: stem.to_string(),
        lineage_depth,
        body,
    })
}

/// Compatibility helper for tests and other in-module callers that explicitly request an
/// immediate write. The consult refire path uses `assemble_spec_refire_draft` and defers this
/// write until after its consult row has committed.
#[cfg(any(test, feature = "test-support"))]
pub fn write_spec_refire_draft(
    caller_directory: &str,
    root_campaign: &CampaignRecord,
    source_id: &str,
    lineage_depth: usize,
    rounds_cap: i64,
    document: &SpecDocument,
    rulings: Option<&str>,
) -> Result<String, ManagerOpError> {
    let mut document = document.clone();
    ensure_spec_refire_required_sections(&mut document);
    if rulings.is_some_and(|rulings| !rulings.trim().is_empty()) {
        close_spec_refire_open_questions(&mut document, lineage_depth);
    }
    let validation_only = root_draft_declares_validation_only(root_campaign);
    let draft = assemble_spec_refire_draft(
        caller_directory,
        root_campaign,
        source_id,
        lineage_depth,
        rounds_cap,
        &document,
        rulings,
        validation_only,
        root_campaign.integration_ref.as_deref(),
        None,
        &root_draft_declared_includes(root_campaign),
        &SliceWorkerDemand::default(),
    )?;
    let path = draft.planned_path()?;
    draft.write_at(&path)
}
