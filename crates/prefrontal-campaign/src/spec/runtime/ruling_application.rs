//! Spec ruling application.

use super::aggregator_admission::{
    aggregator_credit_park_options, InheritedAggregatorLeg, AGGREGATOR_CREDIT_PARK_SCOPE,
};
use super::merge::AggregatorSeat;
use super::*;
use crate::consult::runtime::{synthesizer_pin_is_callers, AdmittedSynthesizerPin};

const RULING_APPLICATION_MAX_ATTEMPTS: i64 = 3;

enum RulingCreditRecovery {
    Retry(AdmittedSynthesizerPin),
    Park(String),
}

impl CampaignService {
    /// Apply a refire's chair rulings to its assembled draft before round 0's panel
    /// reads it, so reviewers do not spend a round demanding rulings that were
    /// already decided. Returns true while the pass holds the panel back.
    ///
    /// The pass is one aggregator leg (prepared in fanout at round 0 under its own
    /// subject) that writes sections through emit_section; its harvest stores the
    /// rewritten document and the outcome row together. Decode failures get up to
    /// two corrective retries; a billing refusal can move to another account within
    /// the same attempt budget. An application refusal or exhausted pass holds the
    /// panel behind an owner decision; the old draft is never reviewed as though
    /// the rulings applied. The outcome row makes this restart-safe.
    pub async fn drive_spec_ruling_application(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        if snapshot.consult.round != 0 || spec_is_mint_only_refire(&snapshot.consult) {
            return Ok(false);
        }
        let campaign_id = snapshot.consult.consult_id.as_str();
        let Some(campaign) = ports
            .store()
            .get_campaign(campaign_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(false);
        };
        if campaign.refired_from.is_none() {
            return Ok(false);
        }
        let recorded = ports
            .store()
            .get_spec_ruling_application(campaign_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if let Some(record) = recorded {
            let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
            if record.outcome != "applied" || record.reason.is_some() {
                if self.accept_parked_spec_ruling_candidate(
                    ports.as_ref(),
                    snapshot,
                    &folder.path,
                )? {
                    // Hold this drive tick; the next one reads the applied outcome.
                    return Ok(true);
                }
                self.park_spec_ruling_application(
                    ports.as_ref(),
                    snapshot,
                    &folder.path,
                    record
                        .reason
                        .as_deref()
                        .unwrap_or("ruling application failed"),
                )?;
                self.end_spec_ruling_park_with_no_way_forward(
                    ports.as_ref(),
                    snapshot,
                    CampaignPhase::Fanout,
                )
                .await?;
                return Ok(true);
            }
            finalize_spec_ruling_application_report(
                &existing_spec_ruling_application_report_path(&folder.path, campaign_id),
                campaign_id,
                spec_ruling_application_has_readers(snapshot),
            )?;
            return Ok(false);
        }
        let document = stored_spec_document(&campaign)?;
        if spec_ruling_application_rulings(&document).is_none() {
            return Ok(false);
        }
        let round_zero = phase_attempts(snapshot, ConsultPhase::Fanout)
            .into_iter()
            .filter(|attempt| attempt.round == 0)
            .collect::<Vec<_>>();
        let pass = round_zero
            .iter()
            .copied()
            .filter(|attempt| attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT)
            .collect::<Vec<_>>();
        let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
        if pass.len() != round_zero.len() {
            // Panel members already hold the unapplied draft (a campaign that
            // entered round 0 before this pass existed); rewriting the document
            // underneath them would split the round across two drafts.
            self.record_spec_ruling_application_fallback(
                ports.as_ref(),
                campaign_id,
                None,
                "the round 0 panel started before the ruling application pass ran",
            )?;
            self.park_spec_ruling_application(
                ports.as_ref(),
                snapshot,
                &folder.path,
                "preflight guard: the round 0 panel started before the ruling application pass ran",
            )?;
            return Ok(true);
        }
        if self.apply_spec_explicit_replacements(
            ports.as_ref(),
            snapshot,
            &folder.path,
            &campaign,
            &document,
        )? {
            return Ok(true);
        }
        let Some(current) = pass
            .iter()
            .copied()
            .max_by_key(|attempt| (attempt.attempt_n, attempt.created_at))
        else {
            self.prepare_spec_aggregator_leg(
                ports.clone(),
                snapshot,
                SpecAggregatorLeg::RulingApplication,
            )
            .await?;
            return Ok(true);
        };
        if self
            .recover_chair_spend(
                ports.as_ref(),
                snapshot,
                current,
                CompletionKind::SubmitTool,
            )
            .await?
        {
            return Ok(true);
        }
        match current.state {
            LlmAttemptState::Prepared
            | LlmAttemptState::Sent
            | LlmAttemptState::Canceling
            | LlmAttemptState::Superseded => Ok(true),
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if current.attempt_n < RULING_APPLICATION_MAX_ATTEMPTS
                    && spec_ruling_application_decode_failure(current) =>
            {
                let round_zero =
                    self.consult_round_zero(ports.as_ref(), &snapshot.consult.consult_id)?;
                let pinned =
                    consult_synthesizer_pin(&snapshot.consult, round_zero.as_ref()).is_some();
                let seat = spec_ruling_application_retry_seat(snapshot, pinned, &pass, current);
                self.prepare_spec_aggregator_leg_on(
                    ports.clone(),
                    snapshot,
                    SpecAggregatorLeg::RulingApplication,
                    seat.as_ref(),
                    current.attempt_n + 1,
                )
                .await?;
                Ok(true)
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead => {
                let (reason, folder) = if spec_ruling_application_credit_failure(current) {
                    match self
                        .recover_spec_ruling_credit(ports.as_ref(), snapshot, &pass, current)
                        .await?
                    {
                        RulingCreditRecovery::Retry(chair) => {
                            self.prepare_spec_aggregator_leg_seated(
                                ports.clone(),
                                snapshot,
                                SpecAggregatorLeg::RulingApplication,
                                AggregatorSeat::Chair(chair),
                                current.attempt_n + 1,
                            )
                            .await?;
                            return Ok(true);
                        }
                        RulingCreditRecovery::Park(reason) => (
                            reason,
                            self.report_folder(ports.as_ref(), &snapshot.consult).await,
                        ),
                    }
                } else {
                    (spec_ruling_application_failure_reason(&pass), folder)
                };
                self.record_spec_ruling_application_fallback_for(
                    ports.as_ref(),
                    campaign_id,
                    current,
                    &reason,
                )?;
                self.park_spec_ruling_application(ports.as_ref(), snapshot, &folder.path, &reason)?;
                Ok(true)
            }
            LlmAttemptState::Canceled => {
                self.record_spec_ruling_application_fallback_for(
                    ports.as_ref(),
                    campaign_id,
                    current,
                    "the ruling application attempt was canceled",
                )?;
                self.park_spec_ruling_application(
                    ports.as_ref(),
                    snapshot,
                    &folder.path,
                    "ruling application attempt was canceled",
                )?;
                Ok(true)
            }
            LlmAttemptState::Replied => {
                // A replied pass attempt is settled together with its outcome row;
                // reaching here without an outcome is not authority to proceed.
                self.record_spec_ruling_application_fallback_for(
                    ports.as_ref(),
                    campaign_id,
                    current,
                    "the ruling application attempt replied without a stored outcome",
                )?;
                self.park_spec_ruling_application(
                    ports.as_ref(),
                    snapshot,
                    &folder.path,
                    "ruling application replied without a stored outcome",
                )?;
                Ok(true)
            }
        }
    }

    async fn recover_spec_ruling_credit(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        pass: &[&LlmAttemptRecord],
        current: &LlmAttemptRecord,
    ) -> Result<RulingCreditRecovery, ManagerOpError> {
        let consult = &snapshot.consult;
        let failure = || spec_ruling_application_failure_reason(pass);
        let no_login = || {
            format!(
            "The rulings weren't applied: every account that can run the pass's model is out of credit. {}",
            failure()
        )
        };
        let round_zero = self.consult_round_zero(ports, &consult.consult_id)?;
        if synthesizer_pin_is_callers(consult, round_zero.as_ref()) {
            return Ok(RulingCreditRecovery::Park(failure()));
        }
        let billing_exhausted = crate::consult::runtime::attempt_billing_exhausted(current);
        if billing_exhausted {
            if let Some(chair) = self
                .retry_chair_after_billing(
                    ports,
                    consult,
                    pass,
                    current,
                    CompletionKind::SubmitTool,
                )
                .await?
            {
                return Ok(RulingCreditRecovery::Retry(chair));
            }
        }
        if current.attempt_n >= RULING_APPLICATION_MAX_ATTEMPTS {
            // Tell the owner the pass gave up after its last try met a credit refusal.
            return Ok(RulingCreditRecovery::Park(format!(
                "The rulings weren't applied: the pass used all its tries, and the last account was out of credit. {}",
                failure()
            )));
        }
        if billing_exhausted {
            return Ok(RulingCreditRecovery::Park(no_login()));
        }
        let Some(route) = frozen_attempt_route_key(current) else {
            return Ok(RulingCreditRecovery::Park(failure()));
        };
        let mut refused = Vec::new();
        for attempt in pass
            .iter()
            .filter(|attempt| spec_ruling_application_credit_failure(attempt))
        {
            let Some(route) = frozen_attempt_route_key(attempt) else {
                continue;
            };
            let payload = ports
                .store()
                .get_llm_attempt_payload(&attempt.attempt_id)
                .map_err(ManagerOpError::store)?
                .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                .unwrap_or_default();
            refused.push((route, payload));
        }

        // Give routing the provider's refusal before asking for another account. The
        // loop below keeps no refused login, whether or not routing took the report.
        self.report_chair_refusal(ports, current).await?;
        let mut exclude = Vec::new();
        while let Some(chair) = self
            .reselect_synthesizer_same_model_excluding(
                consult,
                &route,
                CompletionKind::SubmitTool,
                &exclude,
            )
            .await?
        {
            let candidate = &chair.pin.model;
            let runner = &chair.prompt_params["runner"];
            let already_excluded = exclude.contains(candidate);
            if !already_excluded
                && !refused.iter().any(|(failed_route, payload)| {
                    // A fresh auth pin can run the same public route. With no auth
                    // pin, the public route is the only account identity we have.
                    let auth = &runner["auth"];
                    (failed_route == candidate
                        || (!auth.is_null() && payload["model"]["provider"] == runner["provider"]))
                        && payload["auth"] == *auth
                })
            {
                return Ok(RulingCreditRecovery::Retry(chair));
            }
            self.ctx
                .route_cooldown_recorder
                .cancel_route_decision(&chair.decision_id)
                .await
                .map_err(ManagerOpError::executor)?;
            if already_excluded {
                break;
            }
            // A stale admission can still return the spent login. Excluding its
            // public route on the next select lets routing try another provider.
            exclude.push(chair.pin.model);
        }
        // Tell the owner no account that can run this model has credit left.
        Ok(RulingCreditRecovery::Park(no_login()))
    }

    /// The campaign detail's account of the ruling application pass: `applied` or
    /// `failed` (with the reason and park state) once an outcome is stored, `pending` while an
    /// attempt is live or the refire has not reached round 0, `not_run` for a
    /// refire whose panel started without the pass, and `not_applicable` for a
    /// campaign without refire rulings. The pass is never a review round, so the
    /// view's `countsAsRound` field is always false.
    pub fn spec_ruling_application_view(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        campaign: &CampaignRecord,
    ) -> Result<Value, ManagerOpError> {
        let attempts = snapshot
            .attempts
            .iter()
            .filter(|attempt| attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT)
            .map(|attempt| {
                json!({
                    "attemptId": attempt.attempt_id,
                    "attemptN": attempt.attempt_n,
                    "state": attempt.state.token(),
                    "errorCode": attempt_error_code(attempt),
                })
            })
            .collect::<Vec<_>>();
        let recorded = ports
            .store()
            .get_spec_ruling_application(&campaign.campaign_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let view = match recorded {
            Some(record) => json!({
                "status": if record.outcome == "applied" && record.reason.is_none() { "applied" } else { "failed" },
                "parked": ports.store().spec_resume_reminder_source_is_parked(&campaign.campaign_id).map_err(ManagerOpError::store)?,
                "appliedSections": record.applied_sections,
                "reason": record.reason,
                "attemptId": record.attempt_id,
                "ledger": record.ledger,
            }),
            None => {
                // Whether a refire carries rulings to apply is read from its stored
                // document; an unreadable one is reported as such rather than read
                // as carrying none.
                let has_rulings = if campaign.refired_from.is_some() {
                    match stored_spec_document(campaign) {
                        Ok(document) => spec_ruling_application_rulings(&document).is_some(),
                        Err(error) => {
                            let mut view = json!({
                                "status": "unreadable",
                                "error": error.message,
                                "countsAsRound": false,
                            });
                            view["attempts"] = json!(attempts);
                            return Ok(view);
                        }
                    }
                } else {
                    false
                };
                // A refire that reached its panel (or ended) without an outcome
                // predates the pass; it will never run for that campaign.
                let panel_started = campaign.phase.is_terminal()
                    || snapshot.attempts.iter().any(|attempt| {
                        attempt.phase == ConsultPhase::Fanout
                            && attempt.subject_key != SPEC_RULING_APPLICATION_SUBJECT
                    });
                let status = if !has_rulings && attempts.is_empty() {
                    "not_applicable"
                } else if panel_started {
                    "not_run"
                } else {
                    "pending"
                };
                json!({ "status": status })
            }
        };
        let mut view = view;
        view["countsAsRound"] = json!(false);
        view["attempts"] = json!(attempts);
        if view["status"] != "not_applicable" {
            let path = spec_ruling_application_report_path(
                &default_task_output_directory(),
                &campaign.campaign_id,
            );
            if path.is_file() {
                view["reportPath"] = json!(path.to_string_lossy());
            }
        }
        Ok(view)
    }

    pub async fn complete_spec_ruling_application_report_link(
        &self,
        ports: &dyn CampaignPorts,
        detail: &mut Value,
    ) -> Result<(), ManagerOpError> {
        let Some(view) = detail.get("rulingApplication") else {
            return Ok(());
        };
        if matches!(
            view["status"].as_str(),
            Some("not_applicable" | "unreadable")
        ) || view.get("reportPath").is_some()
        {
            return Ok(());
        }
        let Some(id) = detail["consultId"].as_str() else {
            return Ok(());
        };
        let Some(consult) = ports
            .store()
            .get_consult(id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(());
        };
        let folder = self.report_folder(ports, &consult).await;
        let path = existing_spec_ruling_application_report_path(&folder.path, id);
        if folder.path != default_task_output_directory() || path.is_file() {
            detail["rulingApplication"]["reportPath"] = json!(path.to_string_lossy());
        }
        Ok(())
    }

    /// Persist both sides before committing the fold: after settlement the old
    /// bodies are no longer in the campaign row. The driver finalizes the status
    /// from the durable outcome before allowing a panel or generation leg to read.
    pub fn stage_spec_ruling_application_report(
        &self,
        ports: &dyn CampaignPorts,
        report_path: &Path,
        campaign: &CampaignRecord,
        before: &SpecDocument,
        candidate: &SpecDocument,
        ledger: &Value,
    ) -> Result<(), ManagerOpError> {
        if ports
            .store()
            .get_spec_ruling_application(&campaign.campaign_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            // A replay must not replace the original before bodies with the
            // already-applied fold (or a later round's revisions).
            return Ok(());
        }
        write_spec_ruling_application_report(report_path, campaign, before, candidate, None, ledger)
    }

    pub fn record_spec_ruling_application_fallback_for(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        attempt: &LlmAttemptRecord,
        reason: &str,
    ) -> Result<(), ManagerOpError> {
        self.record_spec_ruling_application_fallback(
            ports,
            campaign_id,
            Some(&attempt.attempt_id),
            reason,
        )
    }

    pub fn record_spec_ruling_application_fallback(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        attempt_id: Option<&str>,
        reason: &str,
    ) -> Result<(), ManagerOpError> {
        let written = ports
            .store()
            .record_spec_ruling_application_fallback(campaign_id, attempt_id, reason, now_ms())
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if written {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: spec {campaign_id} ruling application failed; panel and generation held for an owner decision: {}",
                ruling_fallback_log_cause(attempt_id, reason)
            );
        }
        Ok(())
    }

    /// Apply owner-supplied bodies without an LLM leg. Mixed rulings use these
    /// same bodies as protected input to the ordinary ruling pass and commit only
    /// if that entire pass succeeds.
    pub fn apply_spec_explicit_replacements(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
        campaign: &CampaignRecord,
        document: &SpecDocument,
    ) -> Result<bool, ManagerOpError> {
        let plan = match self.spec_refire_application_plan(ports, campaign, document) {
            Ok(plan) => plan,
            Err(reason) => {
                self.record_spec_ruling_application_fallback(
                    ports,
                    &campaign.campaign_id,
                    None,
                    &reason,
                )?;
                self.park_spec_ruling_application(ports, snapshot, report_folder, &reason)?;
                return Ok(true);
            }
        };
        if plan.replacements.is_empty() && !plan.ordinary.is_empty() {
            return Ok(false);
        }
        let mut candidate = plan.apply(document);
        if let Some(reason) = spec_ruling_budget_failure(document, &candidate) {
            self.record_spec_ruling_application_fallback(
                ports,
                &campaign.campaign_id,
                None,
                &reason,
            )?;
            self.park_spec_ruling_application(ports, snapshot, report_folder, &reason)?;
            return Ok(true);
        }
        if !plan.ordinary.is_empty() {
            return Ok(false);
        }
        if let Err(reason) =
            self.spec_restore_rendered_source_bytes(ports, campaign, &mut candidate, &plan)
        {
            self.record_spec_ruling_application_fallback(
                ports,
                &campaign.campaign_id,
                None,
                &reason,
            )?;
            self.park_spec_ruling_application(ports, snapshot, report_folder, &reason)?;
            return Ok(true);
        }
        if let Some(reason) = spec_ruling_budget_failure(document, &candidate) {
            self.record_spec_ruling_application_fallback(
                ports,
                &campaign.campaign_id,
                None,
                &reason,
            )?;
            self.park_spec_ruling_application(ports, snapshot, report_folder, &reason)?;
            return Ok(true);
        }
        let hashes =
            match self.spec_ruling_unchanged_source_hashes(ports, campaign, &candidate, &plan) {
                Ok(hashes) => hashes,
                Err(reason) => {
                    self.record_spec_ruling_application_fallback(
                        ports,
                        &campaign.campaign_id,
                        None,
                        &reason,
                    )?;
                    self.park_spec_ruling_application(ports, snapshot, report_folder, &reason)?;
                    return Ok(true);
                }
            };
        let ledger =
            json!({"ruling_dispositions": plan.dispositions, "unchanged_section_hashes": hashes});
        // Stage the artifact from the exact candidate that will be stored, after
        // source bytes are restored and every guard has passed.
        let report_path = spec_ruling_application_report_path(report_folder, &campaign.campaign_id);
        self.stage_spec_ruling_application_report(
            ports,
            &report_path,
            campaign,
            document,
            &candidate,
            &ledger,
        )?;
        let outcome = ports
            .store()
            .settle_spec_mechanical_ruling_application_with_ledger(
                &campaign.campaign_id,
                snapshot.consult.phase_epoch,
                &serde_json::to_string(&candidate)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                &plan.replacements.keys().cloned().collect::<Vec<_>>(),
                &ledger.to_string(),
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if outcome == SpecRulingApplicationSettle::Lost {
            let reason =
                "preflight guard: mechanical replacement lost the phase/epoch or no-reader fence";
            self.record_spec_ruling_application_fallback(
                ports,
                &campaign.campaign_id,
                None,
                reason,
            )?;
            self.park_spec_ruling_application(ports, snapshot, report_folder, reason)?;
        } else {
            finalize_spec_ruling_application_report(&report_path, &campaign.campaign_id, false)?;
        }
        // Hold this drive tick; the next one reads the committed outcome.
        Ok(true)
    }

    /// The source fold already carries historical authority. Refire assembly
    /// retains the whole ledger for audit and review, but only changed or newly
    /// supplied rulings may reopen sections in the pre-review application pass.
    pub fn spec_refire_application_plan(
        &self,
        ports: &dyn CampaignPorts,
        campaign: &CampaignRecord,
        document: &SpecDocument,
    ) -> Result<SpecRulingPlan, String> {
        let Some(source_id) = campaign.refired_from.as_deref() else {
            return spec_ruling_plan(document).map_err(|error| error.message);
        };
        let historical_items = match self.spec_ruling_authority_source(ports, source_id)? {
            Some(source) => {
                let source_document =
                    spec_refire_source_document(&source).map_err(|error| error.message)?;
                spec_ruling_items(
                    spec_ruling_application_rulings(&source_document).unwrap_or_default(),
                )
            }
            None => Vec::new(),
        };
        let historical = historical_items
            .iter()
            .map(spec_ruling_identity)
            .collect::<BTreeSet<_>>();
        let mut historical_edits = BTreeMap::<String, usize>::new();
        for item in &historical_items {
            if let Ok((edits, _)) = spec_ruling_edit_spans(item) {
                for edit in edits {
                    *historical_edits.entry(edit.identity).or_default() += 1;
                }
            }
        }
        let mut unchanged = BTreeMap::new();
        let mut new = Vec::new();
        let mut ids = BTreeSet::new();
        for item in spec_ruling_items(spec_ruling_application_rulings(document).unwrap_or_default())
        {
            if !ids.insert(item.id.clone()) {
                return Err(format!(
                    "ruling_ambiguity guard: duplicate ruling id {}",
                    item.id
                ));
            }
            let (pending, has_fresh_edits) =
                spec_ruling_without_historical_edits(&item, &mut historical_edits);
            if (historical.contains(&spec_ruling_identity(&item)) && !has_fresh_edits)
                || pending.is_none()
            {
                unchanged.insert(item.id, "unchanged".to_string());
            } else if let Some(text) = pending {
                new.push(SpecRulingItem { text, ..item });
            }
        }
        let mut scoped = document.clone();
        // Appends start from the stored fold's bytes, not the Markdown round
        // trip used to assemble the successor draft.
        self.spec_restore_rendered_source_bytes(
            ports,
            campaign,
            &mut scoped,
            &SpecRulingPlan::default(),
        )?;
        // Joining the pending bodies before parsing again would attach an
        // unlabelled item to any labelled ruling that happened to precede it.
        let mut plan = spec_ruling_plan_for_items(&scoped, new).map_err(|error| error.message)?;
        plan.dispositions.extend(unchanged);
        Ok(plan)
    }

    /// The nearest campaign, starting at `source_id` and walking up its refire
    /// lineage, whose rulings section actually shaped its fold. A source whose
    /// own ruling application failed kept its predecessor's sections, so the
    /// rulings in its section were never applied: resending one of them must
    /// apply it, not mark it unchanged. The same holds for a refire that ended
    /// before its application step: it has neither a record of that step nor a
    /// round. None when no such ancestor exists.
    pub fn spec_ruling_authority_source(
        &self,
        ports: &dyn CampaignPorts,
        source_id: &str,
    ) -> Result<Option<CampaignRecord>, String> {
        let mut cursor = Some(source_id.to_string());
        let mut seen = BTreeSet::new();
        while let Some(id) = cursor {
            if !seen.insert(id.clone()) {
                return Err(format!(
                    "ruling_source guard: refire lineage cycles at {id}"
                ));
            }
            let campaign = ports
                .store()
                .get_campaign(&id)
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!("ruling_source guard: missing campaign {id}"))?;
            let unapplied = match ports
                .store()
                .get_spec_ruling_application(&id)
                .map_err(|error| error.to_string())?
            {
                Some(record) => record.outcome != "applied" || record.reason.is_some(),
                // A completed refire without a record had nothing to apply.
                None => {
                    campaign.refired_from.is_some()
                        && campaign.phase != CampaignPhase::Done
                        && ports
                            .store()
                            .list_spec_rounds(&id)
                            .map_err(|error| error.to_string())?
                            .is_empty()
                }
            };
            if !unapplied {
                return Ok(Some(campaign));
            }
            cursor = campaign.refired_from;
        }
        Ok(None)
    }

    /// Compare independent source-fold and candidate bytes, not their rendered
    /// Markdown. A replacement may change only its named sections; all other
    /// sections must survive refire assembly and mechanical application intact.
    pub fn spec_ruling_unchanged_source_hashes(
        &self,
        ports: &dyn CampaignPorts,
        campaign: &CampaignRecord,
        candidate: &SpecDocument,
        plan: &SpecRulingPlan,
    ) -> Result<BTreeMap<String, String>, String> {
        let source_id = campaign
            .refired_from
            .as_deref()
            .ok_or("ruling_source guard: no source fold")?;
        let source = ports
            .store()
            .get_campaign(source_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("ruling_source guard: missing campaign {source_id}"))?;
        let source = spec_refire_source_document(&source).map_err(|error| error.message)?;
        let mut hashes = BTreeMap::new();
        for section in source
            .sections
            .keys()
            .chain(candidate.sections.keys())
            .collect::<BTreeSet<_>>()
        {
            if spec_section_key(section) == SPEC_REFIRE_RULINGS_SECTION
                || plan.replacements.contains_key(section)
            {
                continue;
            }
            let before = source.sections.get(section).ok_or_else(|| {
                format!("ruling_unchanged guard: unselected section `{section}` was added")
            })?;
            let after = candidate.sections.get(section).ok_or_else(|| {
                format!("ruling_unchanged guard: unselected section `{section}` was removed")
            })?;
            let hash = sha256_bytes(before.as_bytes());
            if before.as_bytes() != after.as_bytes() || hash != sha256_bytes(after.as_bytes()) {
                return Err(format!("ruling_unchanged guard: unselected section `{section}` differs from source fold"));
            }
            hashes.insert(section.clone(), hash);
        }
        Ok(hashes)
    }

    /// Markdown assembly adds separator newlines and its parser normalizes line
    /// endings. Recognize only that exact round trip, then restore the source's
    /// original bytes before the independent unchanged-section hash check. Other
    /// edits are not normalized away and must fail the hash check.
    pub fn spec_restore_rendered_source_bytes(
        &self,
        ports: &dyn CampaignPorts,
        campaign: &CampaignRecord,
        candidate: &mut SpecDocument,
        plan: &SpecRulingPlan,
    ) -> Result<(), String> {
        let source_id = campaign
            .refired_from
            .as_deref()
            .ok_or("ruling_source guard: no source fold")?;
        let source = ports
            .store()
            .get_campaign(source_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("ruling_source guard: missing campaign {source_id}"))?;
        let mut source = spec_refire_source_document(&source).map_err(|error| error.message)?;
        source
            .sections
            .retain(|key, _| spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION);
        let (rendered, _) = spec_document_sections_from_draft_with_known_sections(
            &format!(
                "{}\n\n## chair rulings (refire)\n",
                render_spec_fold_text(&source)
            ),
            &BTreeMap::new(),
            "",
            &spec_draft_known_section_names(source.sections.keys().map(String::as_str)),
        );
        for (section, body) in source.sections {
            if !plan.replacements.contains_key(&section)
                && candidate.sections.get(&section) == rendered.get(&section)
            {
                candidate.sections.insert(section, body);
            }
        }
        Ok(())
    }

    pub fn park_spec_ruling_application(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
        reason: &str,
    ) -> Result<(), ManagerOpError> {
        self.park_spec_ruling_application_inner(ports, snapshot, report_folder, reason, false)
    }

    pub(super) fn park_spec_ruling_application_credit(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
        reason: &str,
    ) -> Result<(), ManagerOpError> {
        self.park_spec_ruling_application_inner(ports, snapshot, report_folder, reason, true)
    }

    fn park_spec_ruling_application_inner(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
        reason: &str,
        admission_credit: bool,
    ) -> Result<(), ManagerOpError> {
        let id = &snapshot.consult.consult_id;
        let ask_id = spec_ruling_application_park_ask_id(id);
        if AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            return Ok(());
        }
        let campaign = ports
            .store()
            .get_campaign(id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("spec campaign is missing"))?;
        let document: SpecDocument = serde_json::from_str(&campaign.spec_document_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let candidate = self.spec_ruling_application_park_candidate(ports, snapshot, &document)?;
        let candidate_path = spec_ruling_application_report_path(report_folder, id);
        write_spec_ruling_application_report(
            &candidate_path,
            &campaign,
            &document,
            &candidate,
            Some(reason),
            &json!({}),
        )?;
        let report_path = Self::owner_loop_round_report_path(report_folder, id, 0);
        // Only the shrink guard refuses text the owner may have ruled out on
        // purpose, so only its park offers the candidate itself. The guard still
        // refuses first; the owner decides after reading what would be removed.
        let accept =
            (spec_ruling_park_is_shrink_guard(reason) && candidate != document).then(|| {
                let rulings = spec_ruling_plan(&document)
                    .map(|plan| plan.ordinary)
                    .unwrap_or_default();
                let others =
                    match spec_ruling_candidate_other_changes(&rulings, &document, &candidate) {
                        0 => "Every other section is unchanged from the pass.".to_string(),
                        n => {
                            format!("It also changes {n} other sections; read it before accepting.")
                        }
                    };
                format!(
                    " The candidate removes text on purpose? Accept it as written: {}. {others}",
                    candidate_path.display()
                )
            });
        let reason_end = if reason.contains('\n') { "\n\n" } else { ". " };
        let question = if admission_credit {
            InheritedAggregatorLeg::RulingApplication.credit_park_question(id, reason)
        } else {
            let selected_rulings = self
                .spec_refire_application_plan(ports, &campaign, &document)
                .ok()
                .and_then(|plan| {
                    let selected = spec_ruling_items(
                        spec_ruling_application_rulings(&document).unwrap_or_default(),
                    )
                    .into_iter()
                    .filter(|item| {
                        plan.mechanical_sections.contains_key(&item.id)
                            || plan.ordinary_ids.contains(&item.id)
                    })
                    .map(|item| item.id)
                    .collect::<Vec<_>>()
                    .join(", ");
                    (!selected.is_empty())
                        .then(|| format!("Rulings selected for the pass: {selected}. "))
                })
                .unwrap_or_default();
            format!("Campaign {id} is parked: ruling application failed. Failed guard/error: {reason}{reason_end}{selected_rulings}Panel fanout and mint-only generation are blocked; this application is not a review round. The stored fold is intact. Supply corrected rulings (or an append-section, replace-section or replace-span JSON fence) inline and refire with work(action=\"spec\", id=\"{id}\", prompt=\"<corrected rulings>\"); otherwise keep parked.{} Report: {}", accept.as_deref().unwrap_or_default(), report_path.display())
        };
        if let Some(parent) = report_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        }
        let mut question = question;
        let fold_size = spec_fold_size_line(&document);
        let mut report = format!("# Spec ruling application: {id}\n\nStatus: failed; campaign parked. This is not a review round.\n\n{fold_size}\n\n{question}\n");
        // Include the whole stored fold, not only the sections named by the guard.
        let sections = spec_ruling_application_stored_sections_report(&document);
        if report.len() + sections.len() <= crate::spec::slice_reports::REPORT_LIMIT {
            report.push_str(&sections);
        } else {
            let fold_path = owner_loop_fold_sections_path(&report_path);
            let mut sections = sections;
            sections.push_str("\n# Readable stored fold\n");
            for (section, body) in &document.sections {
                if spec_section_key(section) != SPEC_REFIRE_RULINGS_SECTION {
                    sections.push_str(&format!("\n## {section}\n\n{body}\n"));
                }
            }
            prefrontal_base::tracked_io::write(
                prefrontal_core::write_ledger::Domain::Artifacts,
                "",
                &fold_path,
                sections,
            )
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
            let pointer = format!("\n\nCurrent stored fold sections (verbatim replace-section bodies): {}. The fold exceeds the inline report budget.\n", fold_path.display());
            report.push_str(&pointer);
            question.push_str(&pointer);
        }
        prefrontal_base::tracked_io::write(
            prefrontal_core::write_ledger::Domain::Artifacts,
            "",
            &report_path,
            report,
        )
        .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        AskStore::record(ports.store().as_ref(), &RecordAskInput {
            request_id: Some(ask_id),
            recipient_kind: AskRecipientKind::ParentSession,
            asker_session_id: id.clone(), task_id: Some(id.clone()),
            parent_session_id: snapshot.consult.caller_session.clone(),
            owner_instance_id: Some("broca".to_string()),
            question, context: Some(reason.to_string()),
            why_it_matters: (!admission_credit).then(|| "Reviewing or minting the unapplied draft would spend paid work on text the owner overruled.".to_string()),
            reversibility: Some(0.9), scope: Some(if admission_credit { AGGREGATOR_CREDIT_PARK_SCOPE } else { "spec ruling application" }.to_string()),
            material_damage: Some(false), refs: Some(vec![format!("campaign:{id}")]),
            default_decision: Some("keep parked".to_string()),
            silence_policy: Some(AskSilencePolicy { mode: SilencePolicyMode::Block, wait_until: None, effective_autonomy: 0.0 }),
            options: Some({
                if admission_credit {
                    aggregator_credit_park_options()
                } else {
                    let mut options = vec![
                        AskOption { label: "supply corrected rulings and refire".to_string(), description: None, tradeoff: None, recommended: Some(true) },
                        AskOption { label: "keep parked".to_string(), description: None, tradeoff: None, recommended: None },
                    ];
                    // Appended last so the existing options keep their numbers.
                    if accept.is_some() {
                        options.push(AskOption {
                            label: SPEC_RULING_ACCEPT_CANDIDATE_OPTION.to_string(),
                            description: Some(format!("Store {} exactly as the pass wrote it and continue the campaign.", candidate_path.display())),
                            tradeoff: Some("The text the shrink guard refused to drop is removed from the spec.".to_string()),
                            recommended: None,
                        });
                    }
                    options
                }
            }),
            answer_kind: Some(AskAnswerKind::Single), urgency: Some(AskUrgency::High),
            blocking: Some(true), asked_at: Some(now_ms()),
        }).map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(())
    }

    /// The document a failed ruling application pass proposed, as the pass wrote
    /// it: the stored fold with owner replacements applied, then each body the
    /// latest pass attempt emitted written over it, except for the rulings
    /// section and sections an owner replacement protects. A refusal can precede reply
    /// decoding or fold validation, so this is the tool-carried candidate, not
    /// the guarded fold (which may have restored rejected sections). The park
    /// report shows this candidate, and an
    /// owner who accepts it gets this same document, rebuilt from the durable
    /// emission ledger rather than from another pass.
    pub fn spec_ruling_application_park_candidate(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        document: &SpecDocument,
    ) -> Result<SpecDocument, ManagerOpError> {
        let plan = spec_ruling_plan(document).ok();
        let mut candidate = plan
            .as_ref()
            .map(|plan| plan.apply(document))
            .unwrap_or_else(|| document.clone());
        if let Some(attempt) = snapshot
            .attempts
            .iter()
            .filter(|attempt| attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT)
            .max_by_key(|attempt| (attempt.attempt_n, attempt.created_at))
        {
            let emissions = self.load_spec_merge_emission_snapshot(ports, &attempt.attempt_id)?;
            for emission in emissions.emissions {
                let section = document
                    .sections
                    .keys()
                    .find(|section| section.eq_ignore_ascii_case(&emission.section_name))
                    .cloned()
                    .unwrap_or(emission.section_name);
                if spec_section_key(&section) != SPEC_REFIRE_RULINGS_SECTION
                    && !plan
                        .as_ref()
                        .is_some_and(|plan| plan.replacements.contains_key(&section))
                {
                    candidate.sections.insert(section, emission.body);
                }
            }
        }
        Ok(candidate)
    }

    /// Store the parked candidate when the owner answered the park ask with
    /// "Accept the candidate as written". Returns true when this call stored it;
    /// the next drive tick reads the applied outcome and the campaign continues.
    /// Any other answer, or none, leaves the park exactly as it was.
    pub fn accept_parked_spec_ruling_candidate(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
    ) -> Result<bool, ManagerOpError> {
        let id = &snapshot.consult.consult_id;
        let ask_id = spec_ruling_application_park_ask_id(id);
        let Some(ask) = AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        else {
            return Ok(false);
        };
        if ask.canceled_at.is_some()
            || spec_recovery_recorded_option(&ask) != Some(SPEC_RULING_ACCEPT_CANDIDATE_OPTION)
        {
            return Ok(false);
        }
        let campaign = ports
            .store()
            .get_campaign(id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("spec campaign is missing"))?;
        let document = stored_spec_document(&campaign)?;
        let candidate = self.spec_ruling_application_park_candidate(ports, snapshot, &document)?;
        // Every refusal tells the owner, by reopening the park ask they answered:
        // an accept that stored nothing is never used up silently. `logged` is
        // the reason the log line gives; `owner` is the reason the owner reads.
        const FIX_THEN_ANSWER: &str = "Answer again once that is fixed, or keep it parked.";
        let refuse = |logged: String, owner: String, next: &str| -> Result<bool, ManagerOpError> {
            let line = format!("[{PREFRONTAL_MODULE_ID}] WARN: spec {id} keeps its ruling application park; the accepted candidate was not stored: {logged}");
            eprintln!("{line}");
            #[cfg(any(test, feature = "test-support"))]
            if prefrontal_base::test_mode::active() {
                SPEC_RULING_ACCEPT_REFUSALS.with(|refusals| refusals.borrow_mut().push(line));
            }
            self.reopen_spec_ruling_park_ask_after_refused_accept(ports, &ask, &owner, next)?;
            Ok(false)
        };
        // The owner accepted the bodies the report showed. Store them only if the
        // report still lists exactly these bodies (each section's length and hash).
        let report_path = existing_spec_ruling_application_report_path(report_folder, id);
        let report = match std::fs::read_to_string(&report_path) {
            Ok(report) => report,
            Err(error) => {
                let reason = format!("read {}: {error}", report_path.display());
                return refuse(reason.clone(), reason, FIX_THEN_ANSWER);
            }
        };
        if !report.contains(&spec_ruling_application_section_table(
            &document, &candidate,
        )) {
            return refuse(
                format!(
                    "{} no longer shows the candidate the pass wrote",
                    report_path.display()
                ),
                format!("{} changed after the pass wrote it", report_path.display()),
                "Read the report again, then answer.",
            );
        }
        if let Some(reason) = spec_ruling_budget_failure(&document, &candidate) {
            return refuse(reason.clone(), reason, FIX_THEN_ANSWER);
        }
        let plan = match self.spec_refire_application_plan(ports, &campaign, &document) {
            Ok(plan) => plan,
            Err(reason) => return refuse(reason.clone(), reason, FIX_THEN_ANSWER),
        };
        let mut dispositions = plan
            .dispositions
            .iter()
            .map(|(ruling, disposition)| (ruling.clone(), json!(disposition)))
            .collect::<BTreeMap<_, _>>();
        for ruling in &plan.ordinary_ids {
            dispositions.insert(
                ruling.clone(),
                json!("applied: the owner accepted the pass's candidate as written"),
            );
        }
        let ledger = json!({
            "ruling_dispositions": dispositions,
            "owner_accepted_candidate": {"ask": ask_id, "guard": ask.context},
        });
        let applied_sections = candidate
            .sections
            .iter()
            .filter(|(section, body)| document.sections.get(*section) != Some(*body))
            .map(|(section, _)| section.clone())
            .collect::<Vec<_>>();
        let document_json = serde_json::to_string(&candidate)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        write_spec_ruling_application_report(
            &report_path,
            &campaign,
            &document,
            &candidate,
            None,
            &ledger,
        )?;
        let outcome = ports
            .store()
            .accept_spec_ruling_application_candidate(
                id,
                &ask_id,
                snapshot.consult.phase_epoch,
                &document_json,
                &applied_sections,
                &ledger.to_string(),
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        match outcome {
            SpecRulingApplicationSettle::Applied => {
                finalize_spec_ruling_application_report(&report_path, id, false)?;
                Ok(true)
            }
            SpecRulingApplicationSettle::AlreadyRecorded => Ok(false),
            SpecRulingApplicationSettle::Lost => {
                // Nothing was stored: put back the parked report the owner read.
                atomic_write(&report_path, report.as_bytes()).map_err(|error| {
                    ManagerOpError::executor(format!(
                        "restore ruling application report {}: {error}",
                        report_path.display()
                    ))
                })?;
                let reason =
                    "the campaign left round 0 before the candidate could be stored".to_string();
                refuse(reason.clone(), reason, FIX_THEN_ANSWER)
            }
        }
    }

    /// Ask the owner again when their accept stored nothing: the same park ask,
    /// with the same options, reopened with a context whose first line says why
    /// nothing was stored and what to do next. The original guard reason follows
    /// it; a first line left by an earlier refusal is replaced, not stacked.
    pub fn reopen_spec_ruling_park_ask_after_refused_accept(
        &self,
        ports: &dyn CampaignPorts,
        ask: &AskRequest,
        reason: &str,
        next: &str,
    ) -> Result<(), ManagerOpError> {
        let Some(answer) = ask.answer.as_deref() else {
            return Ok(());
        };
        let prefix = format!("Your \"{SPEC_RULING_ACCEPT_CANDIDATE_OPTION}\" was not applied: ");
        let line = format!("{prefix}{reason}, so nothing was stored. {next}");
        let context = ask.context.as_deref().unwrap_or_default();
        let guard = match context.strip_prefix(&prefix) {
            Some(rest) => rest.split_once('\n').map_or("", |(_, guard)| guard),
            None => context,
        };
        ports
            .store()
            .reopen_campaign_ask(
                &ask.request_id,
                answer,
                &format!("{line}\n{guard}"),
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(())
    }

    /// Apply a mint-only refire's chair rulings to its assembled fold before the
    /// generation leg reads it. A mint-only refire runs no panel round, so the
    /// pass that normally runs before round 0 runs here instead, in round 0 merge,
    /// on the same stored model the generation leg uses. A credit refusal can
    /// move that model to a fresh account. Decode failures get the same two
    /// corrective retries as the pre-round-0 pass. Application refusals still park:
    /// minting an unruled fold would ignore the owner's rulings. A fold without a
    /// rulings section skips the pass entirely.
    pub async fn drive_spec_mint_only_ruling_application(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<MintOnlyRulingPass, ManagerOpError> {
        let campaign_id = snapshot.consult.consult_id.as_str();
        if let Some(record) = ports
            .store()
            .get_spec_ruling_application(campaign_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
            if record.outcome == "applied" && record.reason.is_none() {
                finalize_spec_ruling_application_report(
                    &existing_spec_ruling_application_report_path(&folder.path, campaign_id),
                    campaign_id,
                    spec_ruling_application_has_readers(snapshot),
                )?;
            } else if self.accept_parked_spec_ruling_candidate(
                ports.as_ref(),
                snapshot,
                &folder.path,
            )? {
                return Ok(MintOnlyRulingPass::Holding);
            }
            return Ok(if record.outcome == "applied" && record.reason.is_none() {
                MintOnlyRulingPass::Proceed
            } else {
                MintOnlyRulingPass::Failed(
                    record.reason.unwrap_or_else(|| {
                        "the ruling application pass applied no ruling".to_string()
                    }),
                )
            });
        }
        let Some(campaign) = ports
            .store()
            .get_campaign(campaign_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(MintOnlyRulingPass::Proceed);
        };
        let document = stored_spec_document(&campaign)?;
        if spec_ruling_application_rulings(&document).is_none() {
            return Ok(MintOnlyRulingPass::Proceed);
        }
        if snapshot
            .attempts
            .iter()
            .any(|attempt| attempt.subject_key == SPEC_MINT_ONLY_AGGREGATOR_SUBJECT)
        {
            let reason = "preflight guard: mint-only generation started before ruling application";
            self.record_spec_ruling_application_fallback(
                ports.as_ref(),
                campaign_id,
                None,
                reason,
            )?;
            return Ok(MintOnlyRulingPass::Failed(reason.to_string()));
        }
        let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
        if self.apply_spec_explicit_replacements(
            ports.as_ref(),
            snapshot,
            &folder.path,
            &campaign,
            &document,
        )? {
            return Ok(MintOnlyRulingPass::Holding);
        }
        let pass = snapshot
            .attempts
            .iter()
            .filter(|attempt| {
                attempt.phase == ConsultPhase::Merge
                    && attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT
            })
            .collect::<Vec<_>>();
        let Some(current) = pass
            .iter()
            .copied()
            .max_by_key(|attempt| (attempt.attempt_n, attempt.created_at))
        else {
            self.prepare_spec_mint_only_ruling_application_attempt(
                ports.clone(),
                snapshot,
                &campaign,
                &document,
                1,
                None,
            )
            .await?;
            return Ok(MintOnlyRulingPass::Holding);
        };
        if self
            .recover_chair_spend(
                ports.as_ref(),
                snapshot,
                current,
                CompletionKind::SubmitTool,
            )
            .await?
        {
            return Ok(MintOnlyRulingPass::Holding);
        }
        let failure = match current.state {
            LlmAttemptState::Prepared
            | LlmAttemptState::Sent
            | LlmAttemptState::Canceling
            | LlmAttemptState::Superseded => return Ok(MintOnlyRulingPass::Holding),
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if current.attempt_n < RULING_APPLICATION_MAX_ATTEMPTS
                    && spec_ruling_application_decode_failure(current) =>
            {
                self.prepare_spec_mint_only_ruling_application_attempt(
                    ports.clone(),
                    snapshot,
                    &campaign,
                    &document,
                    current.attempt_n + 1,
                    None,
                )
                .await?;
                return Ok(MintOnlyRulingPass::Holding);
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead => {
                if spec_ruling_application_credit_failure(current) {
                    match self
                        .recover_spec_ruling_credit(ports.as_ref(), snapshot, &pass, current)
                        .await?
                    {
                        RulingCreditRecovery::Retry(chair) => {
                            self.prepare_spec_mint_only_ruling_application_attempt(
                                ports.clone(),
                                snapshot,
                                &campaign,
                                &document,
                                current.attempt_n + 1,
                                Some(chair),
                            )
                            .await?;
                            return Ok(MintOnlyRulingPass::Holding);
                        }
                        RulingCreditRecovery::Park(reason) => reason,
                    }
                } else {
                    spec_ruling_application_failure_reason(&pass)
                }
            }
            LlmAttemptState::Canceled => "the ruling application attempt was canceled".to_string(),
            LlmAttemptState::Replied => {
                "the ruling application attempt replied without a stored outcome".to_string()
            }
        };
        // Keep the failed outcome durable so restarts cannot reach generation.
        ports
            .store()
            .record_spec_ruling_application_fallback(
                campaign_id,
                Some(&current.attempt_id),
                &failure,
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(MintOnlyRulingPass::Failed(failure))
    }

    /// Prepare the mint-only ruling application pass: the same emit_section leg,
    /// prompt, and section authorization as the pre-round-0 pass, sent in round 0
    /// merge on the source aggregator's route (or the same model on a new account).
    async fn prepare_spec_mint_only_ruling_application_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        campaign: &CampaignRecord,
        document: &SpecDocument,
        attempt_n: i64,
        recovered: Option<AdmittedSynthesizerPin>,
    ) -> Result<(), ManagerOpError> {
        let plan = self
            .spec_refire_application_plan(ports.as_ref(), campaign, document)
            .map_err(ManagerOpError::invalid)?;
        let prompt = spec_ruling_application_prompt_for_plan(document, &plan).ok_or_else(|| {
            ManagerOpError::corrupt(
                "spec ruling application pass has no chair rulings section to apply",
            )
        })?;
        let prompt = caller_context_prompt(
            campaign.panel_context.as_deref(),
            format!(
                "{prompt}{}",
                spec_ruling_application_decode_recovery_prompt(snapshot)
            ),
        );
        // The rulings section itself is excluded from the authorization, so the
        // emission ledger refuses any attempt to rewrite the rulings.
        let known_sections = spec_ruling_application_sections_for_plan(document, &plan);
        if known_sections.is_empty() {
            return Err(ManagerOpError::corrupt(
                "spec merge section authorization cannot be empty",
            ));
        }
        let Some(mut admitted) = self
            .admitted_spec_mint_only_route(
                ports.as_ref(),
                snapshot,
                InheritedAggregatorLeg::RulingApplication,
                recovered,
            )
            .await?
        else {
            return Ok(());
        };
        let round_zero = self.consult_round_zero(ports.as_ref(), &snapshot.consult.consult_id)?;
        self.mark_chair_spend_option(
            ports.as_ref(),
            &snapshot.consult,
            round_zero.as_ref(),
            &mut admitted.prompt_params,
        )
        .await;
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
                "rulingApplication": true,
                "round": 0,
                (AGGREGATOR_FOLD_BYTES_CONTEXT_KEY): fold_bytes,
            })
            .to_string(),
        ));
        let attempt = self.prepare_consult_attempt(
            ports.clone(),
            &snapshot.consult,
            ConsultPhase::Merge,
            0,
            SPEC_RULING_APPLICATION_SUBJECT,
            attempt_n,
            &admitted.route_key,
            admitted.prompt_params,
            dynamic_message.as_str().to_string(),
            Some(aggregator_material.fixed_prefix().to_string()),
            spec_merge_tool_surface(&[]),
            None,
            route_context,
        )?;
        ports
            .store()
            .authorize_spec_merge_attempt(
                &attempt.attempt_id,
                &known_sections,
                emit_section_tool_budget(known_sections.len()),
            )
            .map_err(|error| match error {
                SpecMergeEmissionError::Store(message) => ManagerOpError::store(message),
                error => ManagerOpError::invalid(error.to_string()),
            })?;
        Ok(())
    }
}

/// Where a mint-only refire stands with its chair rulings before the generation
/// leg: the pass is still running, the fold is ready to mint (ruled, or there
/// were no rulings), or the pass could not apply them, with the reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MintOnlyRulingPass {
    Holding,
    Proceed,
    Failed(String),
}

/// What a log line says about a ruling application that fell back. The reason of a failed
/// attempt can quote the model's reply and a guard's reason can quote the owner's ruling,
/// so the line names only the attempt or the guard. The question that asks the owner how to
/// go on carries the full reason.
fn ruling_fallback_log_cause(attempt_id: Option<&str>, reason: &str) -> String {
    match (attempt_id, reason.split_once(" guard:")) {
        (Some(id), _) => format!("attempt {id}"),
        (None, Some((guard, _))) if !guard.contains(char::is_whitespace) => {
            format!("{guard} guard")
        }
        _ => "the question to the owner names the reason".to_string(),
    }
}

pub fn spec_ruling_application_park_ask_id(campaign_id: &str) -> String {
    format!("spec-ruling-application-failed-{campaign_id}")
}

/// The park ask option that stores a shrink-guarded candidate as the pass
/// wrote it, for a ruling that removes text on purpose.
pub const SPEC_RULING_ACCEPT_CANDIDATE_OPTION: &str = "Accept the candidate as written";

/// Drain the warnings logged on this thread when an accepted candidate was
/// refused and the campaign stayed parked.
#[cfg(any(test, feature = "test-support"))]
pub fn take_spec_ruling_accept_refusals_for_test() -> Vec<String> {
    SPEC_RULING_ACCEPT_REFUSALS.with(|refusals| std::mem::take(&mut *refusals.borrow_mut()))
}

/// Whether a ruling application failed on the move check's shrink guard (a
/// section lost more text than the pass gave to other sections). The guard's
/// reason carries this phrase whichever wrapper reports it.
pub fn spec_ruling_park_is_shrink_guard(reason: &str) -> bool {
    reason.contains("shrink guard:")
}

/// How many sections the candidate changes besides the ones the move check
/// refuses, counted from the candidate itself so the park ask never claims the
/// rest of the spec is untouched when the pass also rewrote other sections.
/// Sections are compared with the stored fold.
pub fn spec_ruling_candidate_other_changes(
    rulings: &str,
    document: &SpecDocument,
    candidate: &SpecDocument,
) -> usize {
    let checked =
        spec_ruling_application_move_check(rulings, &document.sections, &candidate.sections);
    candidate
        .sections
        .iter()
        .filter(|(section, _)| spec_section_key(section) != SPEC_REFIRE_RULINGS_SECTION)
        .filter(|(section, body)| document.sections.get(*section) != Some(*body))
        // A refused section is restored (or dropped, if new) by the check.
        .filter(|(section, body)| checked.sections.get(*section) == Some(*body))
        .count()
}

pub const SPEC_RULING_APPLICATION_PENDING_STATUS: &str =
    "Status: not applied; awaiting durable application outcome. This is not a review round.\n\n";

const SPEC_RULING_APPLICATION_REPORT: &str = "ruling-application.md";

pub fn spec_ruling_application_report_path(folder: &Path, id: &str) -> PathBuf {
    spec_report_path(folder, id, SPEC_RULING_APPLICATION_REPORT)
}

pub(super) fn existing_spec_ruling_application_report_path(folder: &Path, id: &str) -> PathBuf {
    spec_report_path_for_read(folder, id, SPEC_RULING_APPLICATION_REPORT)
}

pub fn write_spec_ruling_application_report(
    path: &Path,
    campaign: &CampaignRecord,
    before: &SpecDocument,
    after: &SpecDocument,
    refusal: Option<&str>,
    ledger: &Value,
) -> Result<(), ManagerOpError> {
    let id = &campaign.campaign_id;
    let status = refusal.map(|reason| format!(
        "Status: not applied; campaign parked. This is not a review round.\n\nRefusal reason: {reason}\n\nCandidate bodies below are NOT APPLIED. The stored fold is intact.\n\n"
    )).unwrap_or_else(|| SPEC_RULING_APPLICATION_PENDING_STATUS.to_string());
    let mut ruling_ids =
        spec_ruling_items(spec_ruling_application_rulings(before).unwrap_or_default())
            .into_iter()
            .map(|item| item.id)
            .collect::<Vec<_>>();
    let rulings = ruling_ids.join(", ");
    let mut report = format!(
        "# Spec ruling application: {id}\n\n{status}Consult id: {id}\n\nSource campaign: {}\n\nRuling ids: {rulings}\n\n## Section bodies before and after\n\nHashes and byte lengths cover the exact stored UTF-8 body bytes, without headings, trimming, or Markdown rendering. On a park, after means candidate, not stored. An absent body is marked absent, not hashed as empty.\n\n{}",
        campaign.refired_from.as_deref().unwrap_or("none"),
        spec_ruling_application_section_table(before, after),
    );
    if let Some(dispositions) = ledger["ruling_dispositions"].as_object() {
        report.push_str(
            "\n## Ruling dispositions\n\n| Ruling | Disposition | Reason |\n| --- | --- | --- |\n",
        );
        // JSON object keys sort lexically (R10 before R2); the owner's ledger
        // order is the order reviewers need when matching rulings to the fold.
        for id in dispositions.keys() {
            if !ruling_ids.contains(id) {
                ruling_ids.push(id.clone());
            }
        }
        let mut seen = BTreeSet::new();
        for id in &ruling_ids {
            if !seen.insert(id) {
                continue;
            }
            let Some(disposition) = dispositions.get(id) else {
                continue;
            };
            let display = serde_json::from_value::<
                prefrontal_core::campaign::spec::SpecRulingDisposition,
            >(disposition.clone())
            .map(|disposition| disposition.to_string())
            .unwrap_or_else(|_| disposition.to_string());
            report.push_str(&format!(
                "| {} | {} | {} |\n",
                spec_member_table_cell(id),
                spec_member_table_cell(&display),
                spec_member_table_cell(ledger["ruling_reasons"][id].as_str().unwrap_or_default())
            ));
        }
    }
    report.push_str(&format!(
        "\n## Ruling-application fold\n\n{}\n",
        render_spec_document_report(after)
    ));
    std::fs::create_dir_all(path.parent().expect("report has a parent"))
        .and_then(|_| atomic_write(path, report.as_bytes()))
        .map_err(|error| {
            ManagerOpError::executor(format!(
                "write ruling application report {}: {error}",
                path.display()
            ))
        })
}

/// The report's before/after table: one row per section with the byte length
/// and SHA-256 of its exact body on each side. Accepting a parked candidate
/// rebuilds this table and stores the candidate only if the report on disk
/// still shows it, so the owner gets the bodies they read, byte for byte.
pub fn spec_ruling_application_section_table(
    before: &SpecDocument,
    after: &SpecDocument,
) -> String {
    let replacements = spec_ruling_plan(before)
        .map(|plan| plan.replacements)
        .unwrap_or_default();
    let mut report = "| Section | Disposition | Before bytes | Before SHA-256 | After bytes | After SHA-256 |\n| --- | --- | ---: | --- | ---: | --- |\n".to_string();
    let sections = before
        .sections
        .keys()
        .chain(after.sections.keys())
        .collect::<BTreeSet<_>>();
    for section in sections {
        let old = before.sections.get(section);
        let new = after.sections.get(section);
        let disposition = if replacements
            .get(section)
            .is_some_and(|replacement| new == Some(replacement))
        {
            "replaced verbatim"
        } else if old == new {
            "unchanged"
        } else {
            "rewritten by ruling"
        };
        let fingerprint = |body: Option<&String>| {
            body.map(|body| {
                // Hash the review package's body, not its rendered Markdown.
                (body.len().to_string(), sha256_bytes(body.as_bytes()))
            })
            .unwrap_or_else(|| ("absent".to_string(), "absent".to_string()))
        };
        let (old_bytes, old_hash) = fingerprint(old);
        let (new_bytes, new_hash) = fingerprint(new);
        report.push_str(&format!(
            "| {} | {disposition} | {old_bytes} | {old_hash} | {new_bytes} | {new_hash} |\n",
            spec_member_table_cell(section)
        ));
    }
    report
}

pub fn spec_ruling_application_has_readers(snapshot: &ConsultSnapshot) -> bool {
    snapshot.attempts.iter().any(|attempt| {
        matches!(attempt.phase, ConsultPhase::Fanout | ConsultPhase::Merge)
            && attempt.subject_key != SPEC_RULING_APPLICATION_SUBJECT
    })
}

/// A crash between the store commit and this write leaves the before/candidate
/// artifact intact. Repeating this step only changes the status, never the fold
/// that later review rounds may already have rewritten.
pub fn finalize_spec_ruling_application_report(
    path: &Path,
    id: &str,
    already_read: bool,
) -> Result<(), ManagerOpError> {
    let report = match std::fs::read_to_string(path) {
        Ok(report) => report,
        // Historical applications predate the artifact and cannot recover their
        // exact before bodies from a campaign that has already run review rounds.
        Err(error) if already_read && error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(ManagerOpError::executor(format!(
                "read ruling application report {}: {error}",
                path.display()
            )))
        }
    };
    let heading = format!("# Spec ruling application: {id}\n\n");
    let body = report.strip_prefix(&heading).ok_or_else(|| {
        ManagerOpError::corrupt(format!(
            "invalid ruling application report header: {}",
            path.display()
        ))
    })?;
    if let Some(body) = body.strip_prefix(SPEC_RULING_APPLICATION_PENDING_STATUS) {
        let applied = format!("{heading}Status: applied. This is not a review round.\n\n{body}");
        atomic_write(path, applied.as_bytes()).map_err(|error| {
            ManagerOpError::executor(format!(
                "finalize ruling application report {}: {error}",
                path.display()
            ))
        })?;
    } else if !body.starts_with("Status: applied. This is not a review round.\n\n") {
        return Err(ManagerOpError::corrupt(format!(
            "invalid ruling application report status: {}",
            path.display()
        )));
    }
    Ok(())
}

/// A malformed answer says nothing about whether the rulings can be applied.
/// Only decoding failures earn retries; fold guards and application refusals
/// still require an owner decision rather than another model's interpretation.
pub fn spec_ruling_application_decode_failure(attempt: &LlmAttemptRecord) -> bool {
    matches!(
        attempt_error_code(attempt).as_deref(),
        Some("aggregator_reply_unparseable" | "aggregator_reply_schema")
    )
}

pub fn spec_ruling_application_decode_recovery_prompt(snapshot: &ConsultSnapshot) -> String {
    let mut failed = snapshot
        .attempts
        .iter()
        .filter(|attempt| {
            attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT
                && matches!(
                    attempt.state,
                    LlmAttemptState::Failed | LlmAttemptState::Dead
                )
                && spec_ruling_application_decode_failure(attempt)
        })
        .collect::<Vec<_>>();
    failed.sort_by_key(|attempt| (attempt.attempt_n, attempt.created_at));
    if failed.is_empty() {
        return String::new();
    }
    let errors = failed
        .iter()
        .map(|attempt| {
            format!(
                "{}: {}",
                attempt.attempt_id,
                spec_merge_last_attempt_error(attempt)
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("\n\nRULING APPLICATION DECODE REFUSAL\n{errors}\nCorrect the listed decode errors. Return exactly one bare JSON object matching spec-aggregator-reply-v1: no prose before or after, and no Markdown fences. Emit any revised section bodies through emit_section again in this attempt; earlier attempts' emissions are not applied.")
}

pub(super) fn spec_ruling_application_credit_failure(attempt: &LlmAttemptRecord) -> bool {
    crate::consult::runtime::attempt_billing_exhausted(attempt)
        || matches!(
            attempt.state,
            LlmAttemptState::Failed | LlmAttemptState::Dead
        ) && attempt
            .error_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .is_some_and(|error| {
                let billing = |code: &str| {
                    prefrontal_base::llm_runner_consumer::is_billing_wall_code(code)
                        || matches!(code, "credential_billing_exhausted" | "credit_insufficient")
                };
                [
                    &error["code"],
                    &error["provider_code"],
                    &error["provider"]["provider_code"],
                    &error["detail"]["routing_code"],
                ]
                .into_iter()
                .filter_map(Value::as_str)
                .any(billing)
            })
}

pub fn spec_ruling_application_failure_reason(attempts: &[&LlmAttemptRecord]) -> String {
    let mut attempts = attempts.to_vec();
    attempts.sort_by_key(|attempt| (attempt.attempt_n, attempt.created_at));
    let errors = attempts
        .iter()
        .map(|attempt| {
            // Fold budget details are a generated table, not provider prose.
            // Keep each row and the total intact in the park notice and reports.
            if let Some(detail) = attempt
                .error_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .filter(|error| error["code"].as_str() == Some(FOLD_OVER_BUDGET))
                .and_then(|error| error["detail"].as_str().map(str::to_owned))
            {
                return format!("{}: {FOLD_OVER_BUDGET}: {detail}", attempt.attempt_id);
            }
            format!(
                "{}: {}",
                attempt.attempt_id,
                spec_merge_last_attempt_error(attempt)
            )
        })
        .collect::<Vec<_>>();
    let separator = if errors.iter().any(|error| error.contains('\n')) {
        "\n\n"
    } else {
        "; "
    };
    let errors = errors.join(separator);
    format!(
        "the ruling application pass failed after {} attempts: {errors}",
        attempts.len()
    )
}

/// After two decode failures on one model, prefer an unused panel model, as a
/// refused round merge does. A synthesizer pin allows no replacement, and a
/// mint-only refire has no panel; either still gets its final corrective retry.
pub fn spec_ruling_application_retry_seat(
    snapshot: &ConsultSnapshot,
    pinned: bool,
    attempts: &[&LlmAttemptRecord],
    current: &LlmAttemptRecord,
) -> Option<PanelMember> {
    if pinned {
        return None;
    }
    let route = frozen_attempt_route_key(current)?;
    let failures = attempts
        .iter()
        .filter(|attempt| {
            matches!(
                attempt.state,
                LlmAttemptState::Failed | LlmAttemptState::Dead
            ) && spec_ruling_application_decode_failure(attempt)
                && frozen_attempt_route_key(attempt).as_ref() == Some(&route)
        })
        .count();
    if failures < 2 {
        return None;
    }
    let used_routes = attempts
        .iter()
        .filter_map(|attempt| frozen_attempt_route_key(attempt))
        .collect::<BTreeSet<_>>();
    let panel = snapshot.panel_round.as_ref()?;
    serde_json::from_str::<Vec<Option<PanelMember>>>(&panel.panel_json)
        .ok()?
        .into_iter()
        .flatten()
        .find(|member| !used_routes.contains(&member.route_key))
}

/// JSON body strings preserve whitespace and embedded Markdown fences, so the
/// owner can copy a complete replacement without reconstructing section text.
pub fn spec_ruling_application_stored_sections_report(document: &SpecDocument) -> String {
    let mut report = "\n## Current stored fold sections\n\nThese are the intact stored sections, not the rejected application. Each block is a complete verbatim replace-section body for a corrected ruling.\n".to_string();
    for (section, body) in &document.sections {
        if spec_section_key(section) == SPEC_REFIRE_RULINGS_SECTION {
            continue;
        }
        let replacement = serde_json::to_string_pretty(
            &json!({"section": spec_section_key(section), "text": body}),
        )
        .expect("section strings serialize as JSON");
        // A section can itself contain a replace-section block. Use a longer
        // outer fence so that its stored text cannot close the report's block.
        let fence = "`".repeat(
            replacement
                .split(|ch| ch != '`')
                .map(str::len)
                .max()
                .unwrap_or(0)
                .max(2)
                + 1,
        );
        report.push_str(&format!(
            "\n### {section}\n\n{fence}replace-section\n{replacement}\n{fence}\n"
        ));
    }
    report
}

/// Opening line of the ruling application message. The aggregator role material
/// (role_base/spec.aggregator/PERSONA.md) carries the instruction for a message
/// that opens with this line; the message itself carries only data.
pub const SPEC_RULING_APPLICATION_MARKER: &str = "RULING APPLICATION PASS";

/// The refire rulings section body, when the campaign document carries a
/// non-empty one. Only a refire assembles this section.
pub fn spec_ruling_application_rulings(document: &SpecDocument) -> Option<&str> {
    document
        .sections
        .iter()
        .find(|(key, _)| spec_section_key(key) == SPEC_REFIRE_RULINGS_SECTION)
        .map(|(_, body)| body.trim())
        .filter(|body| !body.is_empty())
}

/// Sections the ruling application pass may write: every section except the
/// rulings themselves, plus each new section a ruling names (a ruling such as
/// "move the slice block into a new section named `slices`" can only be applied
/// by creating that section).
pub fn spec_ruling_application_sections_for_plan(
    document: &SpecDocument,
    plan: &SpecRulingPlan,
) -> Vec<String> {
    let mut sections = document
        .sections
        .keys()
        .filter(|key| spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION)
        .filter(|key| !plan.replacements.contains_key(*key))
        .cloned()
        .collect::<Vec<_>>();
    let existing = document
        .sections
        .keys()
        .map(|key| spec_section_key(key))
        .collect::<BTreeSet<_>>();
    sections.extend(
        spec_section_references(&plan.ordinary)
            .into_iter()
            .filter(|key| !existing.contains(key) && key != SPEC_REFIRE_RULINGS_SECTION),
    );
    sections
}

/// Section names that `text` refers to as sections: a backticked name shaped like
/// a section key (lowercase letters, digits, underscores) that the word
/// "section" labels directly: just after it ("section `slices`", "section named
/// `slices`") or just before it ("the `slices` section"). A name that merely
/// shares a clause with the word is not a
/// section reference: in "add to section 3's outcomes, replacing `check`" and
/// "the section's `foo` member", the backticked name is a JSON member or some
/// other code. Plain backticked code such as `setup.ts` or `closedBy` is not a
/// reference either.
pub fn spec_section_references(text: &str) -> BTreeSet<String> {
    let mut references = BTreeSet::new();
    let mut rest = 0;
    while let Some(open) = text[rest..].find('`').map(|offset| rest + offset) {
        let Some(close) = text[open + 1..].find('`').map(|offset| open + 1 + offset) else {
            break;
        };
        let name = &text[open + 1..close];
        rest = close + 1;
        let shaped = name.starts_with(|character: char| character.is_ascii_lowercase())
            && name
                .chars()
                .all(|character| matches!(character, 'a'..='z' | '0'..='9' | '_'));
        if !shaped {
            continue;
        }
        let before = text[..open].trim_end().to_ascii_lowercase();
        let after = text[close + 1..].trim_start().to_ascii_lowercase();
        if labelled_before(&before) || labelled_after(&after) {
            references.insert(name.to_string());
        }
    }
    references
}

/// The suffixes recognized before a backticked name by `labelled_before`: the
/// word "section", optionally followed by "named" or "called" ("section
/// `slices`", "section named `slices`"). A preceding "new" is only prose ("a new
/// section named `slices`"), so both spellings are listed.
pub const SPEC_SECTION_LABELS: [&str; 6] = [
    "section",
    "section named",
    "section called",
    "new section",
    "new section named",
    "new section called",
];

/// Whether the lowercase text just before a backticked name ends with one of
/// `SPEC_SECTION_LABELS`: "section `slices`", "a new section named `slices`".
/// "the section's `foo` member" does not, because the possessive ends the word
/// differently: the label has to end exactly where the name starts. The label
/// must also start a word, so "subsection `x`" and "cross-section `x`" are not
/// section references.
pub fn labelled_before(before: &str) -> bool {
    SPEC_SECTION_LABELS.iter().any(|label| {
        before.strip_suffix(label).is_some_and(|head| {
            head.chars()
                .next_back()
                .is_none_or(|c| !(c.is_alphanumeric() || matches!(c, '-' | '_')))
        })
    })
}

/// Whether the lowercase text just after a backticked name starts with the word
/// "section": "the `slices` section", also when a comma or full stop follows
/// ("the `slices` section."). A name that begins the next sentence after an
/// unrelated mention of a section does not count, because "section" would then
/// have to end this one.
pub fn labelled_after(after: &str) -> bool {
    after.strip_prefix("section").is_some_and(|rest| {
        rest.is_empty()
            || rest.starts_with(|c: char| {
                c.is_whitespace() || matches!(c, ',' | '.' | ';' | ':' | ')')
            })
    })
}

pub const SPEC_UNLABELLED_GUIDANCE_ID: &str = "owner-guidance";

/// A ruling's reply key and complete text, including lines after its label.
/// A section without labelled rulings uses a synthetic key so the reply must
/// still record whether the owner's guidance was applied or not applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecRulingItem {
    pub id: String,
    pub text: String,
}

fn spec_ruling_source_heading(line: &str) -> bool {
    line.starts_with("### recorded ")
        || line.starts_with("### supplied chair rulings file")
        || line.starts_with("### legacy supplied chair rulings file")
}

fn spec_ruling_intro_line(line: &str) -> bool {
    let line = line
        .trim()
        .trim_start_matches('#')
        .trim_start()
        .to_ascii_lowercase();
    let title = line.strip_prefix("chair ").unwrap_or(&line);
    matches!(
        title,
        "" | "rulings" | "rulings:" | "rulings follow" | "rulings follow."
    ) || title.starts_with("rulings (") && title.ends_with("):")
}

/// Whether each ledger record contains an explicit ruling label. Plain prose in
/// those records is background; a record made only of unlabelled prose retains
/// the existing synthetic owner-guidance behavior.
fn spec_ruling_records_with_headings(rulings: &str) -> Vec<bool> {
    let mut records = vec![false];
    let mut fence = None;
    for line in rulings.lines() {
        let fenced = spec_draft_fenced_line(line, &mut fence);
        if !fenced && spec_ruling_source_heading(line) {
            records.push(false);
        } else if !fenced && ruling_paragraph_id(line).is_some() {
            *records.last_mut().expect("one ruling record") = true;
        }
    }
    records
}

pub fn spec_ruling_items(rulings: &str) -> Vec<SpecRulingItem> {
    spec_ruling_items_and_context(rulings).0
}

pub(super) fn spec_ruling_items_and_context(
    rulings: &str,
) -> (Vec<SpecRulingItem>, Option<String>) {
    // Refire assembly introduces the ledger with this sentence. It is not
    // owner authority and must not become a synthetic guidance item.
    let rulings = rulings
        .trim_start()
        .strip_prefix(
            "The following chair rulings are normative and override conflicting earlier text.\n\n",
        )
        .unwrap_or(rulings);
    if rulings.trim().is_empty() {
        return (Vec::new(), None);
    }
    let record_headings = spec_ruling_records_with_headings(rulings);
    let mut record_index = 0;
    let mut items = Vec::<SpecRulingItem>::new();
    let mut owner_context = String::new();
    let mut unlabelled = Vec::new();
    let mut source_start = 0;
    let retain_guidance = |items: &mut Vec<SpecRulingItem>, lines: &[&str]| {
        if lines.iter().all(|line| spec_ruling_intro_line(line)) {
            return;
        }
        let text = lines.join("\n");
        let text = text.trim_matches('\n');
        if text.trim().is_empty() {
            return;
        }
        // Separate ledger records may all contain unnumbered guidance. Keep
        // their authority together under the synthetic key, never under the
        // last numbered ruling from a preceding record.
        if let Some(item) = items
            .iter_mut()
            .find(|item| item.id == SPEC_UNLABELLED_GUIDANCE_ID)
        {
            item.text.push_str("\n\n");
            item.text.push_str(text);
        } else {
            items.push(SpecRulingItem {
                id: SPEC_UNLABELLED_GUIDANCE_ID.to_string(),
                text: text.to_string(),
            });
        }
    };
    let retain_context = |owner_context: &mut String, lines: &[&str]| {
        if lines.iter().all(|line| spec_ruling_intro_line(line)) {
            return;
        }
        let text = lines.join("\n");
        let text = text.trim_matches('\n');
        if text.trim().is_empty() {
            return;
        }
        if !owner_context.is_empty() {
            owner_context.push_str("\n\n");
        }
        owner_context.push_str(text);
    };
    let retain_preamble = |items: &mut Vec<SpecRulingItem>,
                           owner_context: &mut String,
                           lines: &[&str],
                           labelled_record: bool| {
        if !labelled_record {
            retain_guidance(items, lines);
            return;
        }
        // Mechanical fences remain rulings even when the owner also supplied
        // background prose. Only text outside those fences changes category.
        let mut guidance = Vec::new();
        let mut background = Vec::new();
        let mut fence = None;
        for line in lines {
            if spec_draft_fenced_line(line, &mut fence) {
                guidance.push(*line);
            } else {
                background.push(*line);
            }
        }
        retain_guidance(items, &guidance);
        retain_context(owner_context, &background);
    };
    let mut fence = None;
    for line in rulings.lines() {
        let fenced = spec_draft_fenced_line(line, &mut fence);
        if !fenced && spec_ruling_source_heading(line) {
            if items.len() == source_start {
                retain_guidance(&mut items, &unlabelled);
            }
            source_start = items.len();
            record_index += 1;
            unlabelled.clear();
            continue;
        }
        // These lines describe ledger provenance, not the ruling body. Excluding
        // them also makes the same ruling comparable across refire projections.
        if !fenced
            && (line.starts_with("Campaign `")
                || line.starts_with("<!-- spec-refire-ledger-projection:"))
        {
            continue;
        }
        unlabelled.push(line);
        // An unlabelled plain mechanical ruling starts its own item, like an
        // unlabelled append: without the split it would glue onto the previous
        // item's prose and no longer parse as a mechanical command.
        let plain_mechanical = !fenced
            && spec_plain_section_command(&SpecRulingItem {
                id: String::new(),
                text: line.to_string(),
            })
            .is_some();
        // A command immediately below a numbered Markdown title is that
        // ruling's body, not a separate unnumbered edit. Splitting it would
        // leave the model with a title whose body was applied elsewhere.
        let continues_heading = plain_mechanical
            && items.len() > source_start
            && items.last().is_some_and(|item| {
                let mut lines = item.text.lines();
                lines.next().is_some_and(|line| {
                    line.trim_start().starts_with('#') && ruling_paragraph_id(line).is_some()
                }) && lines.all(|line| line.trim().is_empty())
            });
        if let Some(id) = (!fenced)
            .then(|| ruling_paragraph_id(line))
            .flatten()
            .or_else(|| (plain_mechanical && !continues_heading).then(String::new))
        {
            if items.len() == source_start {
                let preamble = &unlabelled[..unlabelled.len() - 1];
                if plain_mechanical || preamble.iter().any(|line| !spec_ruling_intro_line(line)) {
                    retain_preamble(
                        &mut items,
                        &mut owner_context,
                        preamble,
                        record_headings[record_index],
                    );
                }
            }
            items.push(SpecRulingItem {
                id,
                text: line.to_string(),
            });
        } else if items.len() > source_start {
            if let Some(item) = items.last_mut() {
                item.text.push('\n');
                item.text.push_str(line);
            }
        }
    }
    let mut append_occurrences = BTreeMap::new();
    for item in items.iter_mut().filter(|item| item.id.is_empty()) {
        // Content-derived ids keep unnumbered appends stable across ledger
        // projections, so a later refire does not apply old appends again.
        let hash = sha256_bytes(item.text.trim_end_matches('\n').as_bytes());
        let occurrence = append_occurrences.entry(hash.clone()).or_insert(0);
        *occurrence += 1;
        item.id = format!("{SPEC_UNLABELLED_GUIDANCE_ID}-append-{hash}-{occurrence}");
    }
    if items.len() == source_start {
        // With no explicit labels, unlabelled authority keeps its applied /
        // not-applied trace under the synthetic key. A list-intro line alone
        // is not authority and produces no item.
        retain_guidance(&mut items, &unlabelled);
    }
    (items, (!owner_context.is_empty()).then_some(owner_context))
}

/// Prose wrapping is insignificant, but whitespace inside a command or other
/// code span can change its meaning and must remain part of ruling identity.
pub fn spec_ruling_normalized_prose(text: &str) -> String {
    let mut spans = inline_markdown_code_ranges(text).into_iter().peekable();
    let mut normalized = String::new();
    let mut space = false;
    for (offset, character) in text.char_indices() {
        while spans.peek().is_some_and(|range| range.end <= offset) {
            spans.next();
        }
        let code = spans.peek().is_some_and(|range| range.contains(&offset));
        if !code && character.is_whitespace() {
            space = true;
        } else {
            if space && !normalized.is_empty() {
                normalized.push(' ');
            }
            space = false;
            normalized.push(character);
        }
    }
    normalized
}

pub fn spec_ruling_identity(item: &SpecRulingItem) -> (String, String) {
    if let Ok((edits, prose)) = spec_fenced_ruling_parts(item) {
        if !edits.is_empty() && prose.is_empty() {
            // A ruling made only of section edits is identified by the edits
            // themselves, so a later answer that copies just the fence, drops
            // its title or reformats its JSON counts as the same ruling, not a
            // second one applied again.
            let edits = edits
                .iter()
                .map(|edit| (&edit.section, &edit.operation))
                .collect::<Vec<_>>();
            return (
                "section-edits".into(),
                serde_json::to_string(&edits).expect("section edits serialize"),
            );
        }
    }
    // Mechanical body whitespace is authoritative; ordinary ruling whitespace
    // is normalized only for identifying unchanged historical guidance.
    let body = if spec_plain_section_append(item).is_some()
        || spec_plain_section_replace(item).is_some()
    {
        item.text.trim_start().trim_end_matches('\n').to_string()
    } else if spec_has_section_edit_fence(&item.text) {
        item.text.trim().to_string()
    } else {
        spec_ruling_normalized_prose(&item.text)
    };
    (item.id.clone(), body)
}

pub struct SpecRulingEditSpan {
    pub(super) identity: String,
    text: String,
}

/// Compare mechanical edits by their complete parsed payload, independent of
/// labels, JSON formatting, and the other edits sharing an unnumbered ruling.
pub fn spec_ruling_edit_spans(
    item: &SpecRulingItem,
) -> Result<(Vec<SpecRulingEditSpan>, String), ManagerOpError> {
    let identity = |section: &str, operation: &SpecSectionEditOperation| {
        serde_json::to_string(&(section, operation)).expect("section edits serialize")
    };
    let plain = if let Some(edit) = spec_plain_section_append(item) {
        Some(identity(
            &edit.section,
            &SpecSectionEditOperation::Append(edit.text),
        ))
    } else {
        spec_plain_section_replace(item).map(|edit| {
            identity(
                &edit.section,
                &SpecSectionEditOperation::ReplaceSpan {
                    old: edit.old,
                    new: edit.new,
                    occurrence: edit.occurrence,
                },
            )
        })
    };
    if let Some(identity) = plain {
        return Ok((
            vec![SpecRulingEditSpan {
                identity,
                text: item.text.clone(),
            }],
            String::new(),
        ));
    }
    let (edits, prose) = spec_fenced_ruling_parts(item)?;
    Ok((
        edits
            .into_iter()
            .map(|edit| SpecRulingEditSpan {
                identity: identity(&edit.section, &edit.operation),
                text: edit.fence,
            })
            .collect(),
        prose,
    ))
}

/// The predecessor's spec_document_json already includes applied edits. Ledger
/// projection can merge their unnumbered fences with fresh ones, so whole-ruling
/// identity is insufficient. Consume one historical copy per matching edit,
/// leaving additional copies and ordinary guidance to be applied normally.
/// The flag reports whether any mechanical edits remain.
pub fn spec_ruling_without_historical_edits(
    item: &SpecRulingItem,
    historical: &mut BTreeMap<String, usize>,
) -> (Option<String>, bool) {
    let Ok((edits, prose)) = spec_ruling_edit_spans(item) else {
        return (Some(item.text.clone()), true);
    };
    let mut text = item.text.clone();
    let mut remaining = edits.len();
    for edit in edits {
        if let Some(count) = historical
            .get_mut(&edit.identity)
            .filter(|count| **count > 0)
        {
            *count -= 1;
            remaining -= 1;
            text = text.replacen(&edit.text, "", 1);
        }
    }
    (
        (remaining > 0 || !prose.is_empty()).then_some(text),
        remaining > 0,
    )
}

/// Section-edit fences are machine data, not requests for paraphrasing.
/// JSON escaping preserves Markdown headings, ruling-like lines, and trailing
/// whitespace in the body without confusing the rulings ledger parser.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecSectionEdit {
    section: String,
    text: String,
}

#[derive(Default)]
pub struct SpecRulingPlan {
    // Final bodies after all mechanical edits, in ruling order. Keeping these
    // separate also prevents the aggregator from rewriting their sections.
    pub replacements: BTreeMap<String, String>,
    pub ordinary: String,
    pub ordinary_ids: Vec<String>,
    pub dispositions: BTreeMap<String, String>,
    mechanical_sections: BTreeMap<String, BTreeSet<String>>,
}

/// Fail closed when the owner names any section, even if the model calls the
/// ruling process-only. Section keys also accept their space/hyphen spellings;
/// whole-word matching avoids treating an unrelated longer identifier as a key.
pub fn spec_ruling_demands_change(text: &str, document: &SpecDocument) -> bool {
    if spec_has_section_edit_fence(text) {
        return true;
    }
    if text.split('`').skip(1).step_by(2).any(|name| {
        name.starts_with(|c: char| c.is_ascii_lowercase())
            && name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    }) {
        return true;
    }
    spec_ruling_names_fold_section(text, document)
}

/// Whether `text` names a fold section in prose: a section key of the document
/// or one of the required draft sections, in its stored, key, space or hyphen
/// spelling, matched as a whole word.
pub fn spec_ruling_names_fold_section(text: &str, document: &SpecDocument) -> bool {
    document
        .sections
        .keys()
        .map(String::as_str)
        .chain([
            "intent",
            "constraints",
            "acceptance_sketch",
            "non_goals",
            "open_questions",
        ])
        .any(|section| spec_ruling_names_section(text, section))
}

pub fn spec_ruling_names_section(text: &str, section: &str) -> bool {
    let prose = text.to_ascii_lowercase();
    let word_char = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let key = spec_section_key(section);
    [
        section.to_ascii_lowercase(),
        key.clone(),
        key.replace('_', " "),
        key.replace('_', "-"),
    ]
    .iter()
    .filter(|name| !name.is_empty())
    .any(|name| {
        prose.match_indices(name.as_str()).any(|(start, _)| {
            !prose[..start].chars().next_back().is_some_and(word_char)
                && !prose[start + name.len()..]
                    .chars()
                    .next()
                    .is_some_and(word_char)
        })
    })
}

pub fn spec_ruling_emission_refusal(missing: &[String], rulings: &str) -> String {
    let items = spec_ruling_items(rulings);
    let mut unmatched = false;
    let sections = missing
        .iter()
        .map(|section| {
            let mentions = items
                .iter()
                .filter(|item| spec_ruling_names_section(&item.text, section))
                .filter_map(|item| item.text.lines().next())
                .collect::<Vec<_>>()
                .join("; ");
            if mentions.is_empty() {
                unmatched = true;
                format!("{section} (no ruling names this section)")
            } else {
                format!("{section} (mentioned in: {mentions})")
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let mut message = format!("No changed text for selected sections: {sections}.");
    if unmatched && !items.is_empty() {
        // The reply selects sections, but does not map each section to a ruling.
        let headings = items
            .iter()
            .filter_map(|item| item.text.lines().next())
            .collect::<Vec<_>>()
            .join("; ");
        message.push_str(&format!(" Rulings in this pass: {headings}"));
    }
    message.push_str(" Use an append-section or replace-section JSON fence for mechanical edits.");
    message
}

#[test]
fn missing_section_does_not_attribute_the_aggregators_choice_to_an_unrelated_ruling() {
    let message = spec_ruling_emission_refusal(
        &["non_goals".into(), "constraints".into()],
        "R1. Do not mint.\n\nR2. Update the constraints.",
    );
    assert!(
        message.contains("non_goals (no ruling names this section)"),
        "{message}"
    );
    assert!(
        message.contains("constraints (mentioned in: R2. Update the constraints.)"),
        "{message}"
    );
    assert_eq!(message.matches("Do not mint.").count(), 1);
    assert!(message.contains("Rulings in this pass: R1. Do not mint."));
}

pub fn spec_ruling_targets_only_slice_plan(text: &str, document: &SpecDocument) -> bool {
    super::slice_plan_rulings::targets_only_slice_plan(text, document)
}

/// The disposition recorded for a ruling that governs only the slice plan.
pub const SPEC_RULING_SLICE_PLAN_ONLY_DISPOSITION: &str =
    "slice plan only: no fold section changes; the slice plan follows this ruling";

impl SpecRulingPlan {
    pub fn apply(&self, document: &SpecDocument) -> SpecDocument {
        let mut candidate = document.clone();
        candidate.sections.extend(self.replacements.clone());
        candidate
    }
}

pub fn spec_ruling_plan(document: &SpecDocument) -> Result<SpecRulingPlan, ManagerOpError> {
    let items = spec_ruling_items(spec_ruling_application_rulings(document).unwrap_or_default());
    spec_ruling_plan_for_items(document, items)
}

fn spec_ruling_plan_for_items(
    document: &SpecDocument,
    items: Vec<SpecRulingItem>,
) -> Result<SpecRulingPlan, ManagerOpError> {
    let mut replacements = BTreeMap::new();
    let mut ordinary = Vec::new();
    let mut ordinary_ids = Vec::new();
    let mut dispositions = BTreeMap::new();
    let mut mechanical_sections: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut ids = BTreeSet::new();
    for item in items {
        if !ids.insert(item.id.clone()) {
            return Err(ManagerOpError::invalid(format!(
                "ruling_ambiguity guard: duplicate ruling id {}",
                item.id
            )));
        }
        let plain_append = spec_plain_section_append(&item);
        let plain_replace = spec_plain_section_replace(&item);
        if spec_plain_section_command(&item).is_some()
            && plain_append.is_none()
            && plain_replace.is_none()
        {
            return Err(ManagerOpError {
                code: "plain_section_ruling_format",
                message: format!("The ruling line {:?} starts like a section edit but doesn't parse, so nothing was applied. Quote each span with the same number of backticks on both sides (use ``double`` backticks around text that contains backticks), give an occurrence of 1 or more when the span appears more than once, and leave nothing after the closing quote. To replace a whole section, use a replace-section fence.", item.text.lines().next().unwrap_or_default()),
            });
        }
        if plain_append.is_none()
            && plain_replace.is_none()
            && !spec_has_section_edit_fence(&item.text)
        {
            if spec_ruling_targets_only_slice_plan(&item.text, document) {
                dispositions.insert(item.id, SPEC_RULING_SLICE_PLAN_ONLY_DISPOSITION.to_string());
                continue;
            }
            let mut item = item;
            if item.id == SPEC_UNLABELLED_GUIDANCE_ID {
                let (fold, plan_only) =
                    super::slice_plan_rulings::partition_numbered_guidance(&item.text, document);
                for index in plan_only {
                    dispositions.insert(
                        format!("{SPEC_UNLABELLED_GUIDANCE_ID}-slice-plan-{index}"),
                        SPEC_RULING_SLICE_PLAN_ONLY_DISPOSITION.to_string(),
                    );
                }
                item.text = fold;
            }
            ordinary_ids.push(item.id);
            ordinary.push(item.text);
            continue;
        }
        if let Some(append) = plain_append {
            mechanical_sections
                .entry(item.id.clone())
                .or_default()
                .insert(append.section.clone());
            spec_apply_section_edit(document, &mut replacements, &item.id, append, true)
                .map_err(|error| spec_plain_section_refusal(&item, error))?;
            dispositions.insert(item.id, "appended".to_string());
            continue;
        }
        if let Some(replace) = plain_replace {
            mechanical_sections
                .entry(item.id.clone())
                .or_default()
                .insert(replace.section.clone());
            spec_apply_section_replace(document, &mut replacements, &item.id, replace)
                .map_err(|error| spec_plain_section_refusal(&item, error))?;
            dispositions.insert(item.id, "replaced".to_string());
            continue;
        }
        let (edits, prose) = spec_fenced_ruling_parts(&item)?;
        for edit in edits {
            mechanical_sections
                .entry(item.id.clone())
                .or_default()
                .insert(edit.section.clone());
            let disposition = match edit.operation {
                SpecSectionEditOperation::Append(text) => {
                    spec_apply_section_edit(
                        document,
                        &mut replacements,
                        &item.id,
                        SpecSectionEdit {
                            text: normalize_section_edit_directory_aliases(text, &edit.section),
                            section: edit.section,
                        },
                        true,
                    )?;
                    "appended"
                }
                SpecSectionEditOperation::Replace(text) => {
                    spec_apply_section_edit(
                        document,
                        &mut replacements,
                        &item.id,
                        SpecSectionEdit {
                            text: normalize_section_edit_directory_aliases(text, &edit.section),
                            section: edit.section,
                        },
                        false,
                    )?;
                    "replaced"
                }
                SpecSectionEditOperation::ReplaceSpan {
                    old,
                    new,
                    occurrence,
                } => {
                    spec_apply_section_replace(
                        document,
                        &mut replacements,
                        &item.id,
                        SpecSectionReplace {
                            new: normalize_section_edit_directory_aliases(new, &edit.section),
                            section: edit.section,
                            old,
                            occurrence,
                        },
                    )?;
                    "replaced"
                }
            };
            dispositions.insert(item.id.clone(), disposition.to_string());
        }
        if !prose.is_empty() {
            ordinary_ids.push(item.id.clone());
            ordinary.push(item.text);
        }
    }
    Ok(SpecRulingPlan {
        replacements,
        ordinary: ordinary.join("\n\n"),
        ordinary_ids,
        dispositions,
        mechanical_sections,
    })
}

// Normalize only the inserted text. The ledger keeps the original ruling for
// audit and historical edit matching; `old` must still match source bytes.
fn normalize_section_edit_directory_aliases(mut text: String, section: &str) -> String {
    let aliases =
        scan_spec_path_citations(&text, &BTreeSet::new(), Some(section)).directory_aliases;
    for range in aliases.into_iter().rev() {
        text.replace_range(range, "");
    }
    text
}

pub struct SpecFencedSectionEdit {
    pub(super) section: String,
    pub(super) operation: SpecSectionEditOperation,
    pub(super) fence: String,
}

#[derive(serde::Serialize)]
pub enum SpecSectionEditOperation {
    Append(String),
    Replace(String),
    ReplaceSpan {
        old: String,
        new: String,
        occurrence: Option<usize>,
    },
}

pub fn spec_has_section_edit_fence(text: &str) -> bool {
    ["```replace-section", "```append-section", "```replace-span"]
        .iter()
        .any(|fence| text.contains(fence))
}

/// Separate mechanical fences from real prose. Only a numbered ruling's first
/// line is a section-edit title; an unnumbered sentence before a fence is guidance.
pub fn spec_fenced_ruling_parts(
    item: &SpecRulingItem,
) -> Result<(Vec<SpecFencedSectionEdit>, String), ManagerOpError> {
    let mut rest = item.text.as_str();
    let mut edits = Vec::new();
    let mut prose = Vec::new();
    while let Some((offset, fence, kind)) = [
        ("```replace-section", "replace_section"),
        ("```append-section", "append_section"),
        ("```replace-span", "replace_span"),
    ]
    .into_iter()
    .filter_map(|(fence, kind)| rest.find(fence).map(|offset| (offset, fence, kind)))
    .min_by_key(|(offset, _, _)| *offset)
    {
        let (before, after) = (&rest[..offset], &rest[offset + fence.len()..]);
        let before = if edits.is_empty()
            && ruling_paragraph_id(before.lines().next().unwrap_or_default()).is_some()
        {
            before.split_once('\n').map_or("", |(_, body)| body)
        } else {
            before
        };
        if !before.trim().is_empty() {
            prose.push(before.trim().to_string());
        }
        let wording = if kind == "replace_span" {
            "a replace-span fence holds one JSON object {\"section\", \"old\", \"new\", \"occurrence\"?}: "
        } else {
            ""
        };
        let format_error =
            |detail| ManagerOpError::invalid(format!("{kind}_format guard: {wording}{detail}"));
        let payload = after.strip_prefix('\n').ok_or_else(|| {
            format_error(format!("{} requires a newline after the fence", item.id))
        })?;
        let (json, tail) = payload.split_once("\n```").ok_or_else(|| {
            format_error(format!("{} has an unclosed section-edit fence", item.id))
        })?;
        let (section, operation) = if kind == "replace_span" {
            let edit: SpecSectionReplace = serde_json::from_str(json)
                .map_err(|error| format_error(format!("{}: {error}", item.id)))?;
            if edit.old.is_empty() || edit.occurrence == Some(0) {
                return Err(format_error(format!(
                    "{}: old must be nonempty and occurrence must be at least 1",
                    item.id
                )));
            }
            (
                edit.section,
                SpecSectionEditOperation::ReplaceSpan {
                    old: edit.old,
                    new: edit.new,
                    occurrence: edit.occurrence,
                },
            )
        } else {
            let edit: SpecSectionEdit = serde_json::from_str(json)
                .map_err(|error| format_error(format!("{}: {error}", item.id)))?;
            (
                edit.section,
                if kind == "append_section" {
                    SpecSectionEditOperation::Append(edit.text)
                } else {
                    SpecSectionEditOperation::Replace(edit.text)
                },
            )
        };
        edits.push(SpecFencedSectionEdit {
            section,
            operation,
            fence: rest[offset..rest.len() - tail.len()].to_string(),
        });
        rest = tail;
    }
    if !rest.trim().is_empty() {
        prose.push(rest.trim().to_string());
    }
    Ok((edits, prose.join("\n\n")))
}

pub fn spec_plain_section_ruling_text(item: &SpecRulingItem) -> &str {
    let text = item
        .text
        .trim_start()
        .trim_start_matches(['#', '-', '*'])
        .trim_start();
    let projected = super::refire_ruling_ids::projected_ruling_label(text);
    let (text, id) = if let Some((_, original)) = projected {
        (original, ruling_paragraph_id(original).unwrap_or_default())
    } else {
        (text, item.id.clone())
    };
    let text =
        if let Some(number) = projected.and_then(|_| super::refire::markdown_ruling_number(text)) {
            text[number.len() + 1..].trim_start()
        } else if !id.is_empty() {
            text.strip_prefix(&id).map_or(text, |tail| {
                tail.trim_start_matches([':', '.', ')']).trim_start()
            })
        } else {
            text
        };
    // Markdown titles can introduce a plain command on the following line.
    // Inline commands keep their first line and all literal continuation text.
    if item.text.trim_start().starts_with('#') {
        if let Some((title, body)) = text.split_once('\n') {
            if !["Add to ", "Append to ", "Replace in "]
                .iter()
                .any(|prefix| title.starts_with(prefix))
            {
                return body.trim_start();
            }
        }
    }
    text
}

/// Recognize the command prefix even when the payload is malformed, so an
/// intended section edit cannot silently become ordinary model guidance.
pub fn spec_plain_section_command(item: &SpecRulingItem) -> Option<()> {
    let text = spec_plain_section_ruling_text(item);
    let tail = text
        .strip_prefix("Replace in ")
        .or_else(|| text.strip_prefix("Add to "))
        .or_else(|| text.strip_prefix("Append to "))?;
    let (head, _) = tail.split_once(':')?;
    let section = head
        .split_once(" (occurrence ")
        .map_or(head, |(section, _)| section);
    (!section.is_empty() && spec_section_key(section) == section).then_some(())
}

pub fn spec_plain_section_refusal(item: &SpecRulingItem, error: ManagerOpError) -> ManagerOpError {
    ManagerOpError {
        code: error.code,
        message: format!(
            "The ruling line {:?} was refused, so nothing was applied: {}",
            item.text.lines().next().unwrap_or_default(),
            error.message
        ),
    }
}

/// The command must start the ruling, after an optional ruling id. One space
/// after the colon is a separator; all remaining text is the appended body.
pub fn spec_plain_section_append(item: &SpecRulingItem) -> Option<SpecSectionEdit> {
    let text = spec_plain_section_ruling_text(item);
    let tail = text
        .strip_prefix("Add to ")
        .or_else(|| text.strip_prefix("Append to "))?;
    let (section, text) = tail.split_once(':')?;
    if section.is_empty() || spec_section_key(section) != section {
        return None;
    }
    Some(SpecSectionEdit {
        section: section.to_string(),
        text: text
            .strip_prefix(' ')
            .unwrap_or(text)
            .trim_end_matches('\n')
            .to_string(),
    })
}

/// A mechanical textual replacement ruling: `Replace in <section>:` plus an
/// optional ` (occurrence N)` selector, then `` `old text` with `new text` ``.
/// The span must occur exactly once in the section body, or exactly at the
/// selected 1-based occurrence when the selector names one. Like the plain
/// append form, an optional ruling id may precede the command, and the section
/// must be a canonical key.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecSectionReplace {
    section: String,
    occurrence: Option<usize>,
    old: String,
    new: String,
}

pub fn spec_plain_section_replace(item: &SpecRulingItem) -> Option<SpecSectionReplace> {
    let text = spec_plain_section_ruling_text(item).trim_end_matches('\n');
    let tail = text.strip_prefix("Replace in ")?;
    let (head, body) = tail.split_once(':')?;
    let (section, occurrence) = match head.strip_suffix(')') {
        Some(inner) => {
            let (section, occurrence) = inner.split_once(" (occurrence ")?;
            (section, Some(occurrence.parse::<usize>().ok()?))
        }
        None => (head, None),
    };
    if section.is_empty() || spec_section_key(section) != section {
        return None;
    }
    if occurrence.is_some_and(|selected| selected < 1) {
        return None;
    }
    let body = body.strip_prefix(' ').unwrap_or(body);
    let (old, rest) = spec_backtick_span(body)?;
    let rest = rest.strip_prefix(" with ")?;
    let (new, rest) = spec_backtick_span(rest)?;
    if !rest.is_empty() {
        return None;
    }
    if old.is_empty() {
        return None;
    }
    Some(SpecSectionReplace {
        section: section.to_string(),
        occurrence,
        old: old.to_string(),
        new: new.to_string(),
    })
}

/// A Markdown code span closes at the next backtick run of exactly the opening
/// width. Shorter or longer runs belong to the quoted text.
pub fn spec_backtick_span(text: &str) -> Option<(&str, &str)> {
    let bytes = text.as_bytes();
    let width = bytes.iter().take_while(|byte| **byte == b'`').count();
    if width == 0 {
        return None;
    }
    let mut at = width;
    while at < bytes.len() {
        if bytes[at] != b'`' {
            at += 1;
            continue;
        }
        let start = at;
        while at < bytes.len() && bytes[at] == b'`' {
            at += 1;
        }
        if at - start == width {
            let span = &text[width..start];
            // CommonMark padding lets a span begin or end with a backtick
            // without merging that backtick into its delimiter.
            let span = if span.starts_with(' ')
                && span.ends_with(' ')
                && span.bytes().any(|byte| byte != b' ')
            {
                &span[1..span.len() - 1]
            } else {
                span
            };
            return Some((span, &text[at..]));
        }
    }
    None
}

pub fn spec_apply_section_edit(
    document: &SpecDocument,
    bodies: &mut BTreeMap<String, String>,
    ruling: &str,
    edit: SpecSectionEdit,
    append: bool,
) -> Result<(), ManagerOpError> {
    let kind = if append { "append" } else { "replace" };
    let section = document
        .sections
        .keys()
        .find(|key| spec_section_key(key) == edit.section)
        .filter(|key| spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION)
        .ok_or_else(|| ManagerOpError {
            code: if append {
                "append_section_target"
            } else {
                "replace_section_target"
            },
            message: format!(
                "{kind}_section_target guard: {ruling} names unknown or protected section `{}`",
                edit.section
            ),
        })?;
    if append {
        let body = bodies
            .entry(section.clone())
            .or_insert_with(|| document.sections[section].clone());
        body.push_str("\n\n");
        body.push_str(&edit.text);
    } else {
        bodies.insert(section.clone(), edit.text);
    }
    Ok(())
}

/// Replace one span of a section body in place, against the body as earlier
/// mechanical rulings in the same application left it. The span must occur
/// exactly once, or exactly at the selected 1-based occurrence: zero or
/// ambiguous occurrences refuse and name the count, so a ruling that names
/// stale or repeated text fails closed instead of editing the wrong span.
pub fn spec_apply_section_replace(
    document: &SpecDocument,
    bodies: &mut BTreeMap<String, String>,
    ruling: &str,
    edit: SpecSectionReplace,
) -> Result<(), ManagerOpError> {
    let section = document
        .sections
        .keys()
        .find(|key| spec_section_key(key) == edit.section)
        .filter(|key| spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION)
        .ok_or_else(|| ManagerOpError {
            code: "replace_section_target",
            message: format!(
                "replace_section_target guard: {ruling} names unknown or protected section `{}`",
                edit.section
            ),
        })?;
    let body = bodies
        .entry(section.clone())
        .or_insert_with(|| document.sections[section].clone());
    let hits = body
        .match_indices(&edit.old)
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let count = hits.len();
    let selected = match edit.occurrence {
        Some(selected) if selected >= 1 && selected <= count => selected,
        Some(selected) => return Err(ManagerOpError {
            code: "replace_section_occurrence",
            message: format!("replace_section_occurrence guard: {ruling} selects occurrence {selected} of `{}` in `{}` but it occurs {count} time(s); name an occurrence between 1 and {count} or correct the span", edit.old, edit.section),
        }),
        None if count == 1 => 1,
        None => return Err(ManagerOpError {
            code: "replace_section_occurrence",
            message: format!("replace_section_occurrence guard: {ruling} names `{}` in `{}` which occurs {count} time(s); it must occur exactly once, or name the intended one with `Replace in {} (occurrence N):`", edit.old, edit.section, edit.section),
        }),
    };
    let at = hits[selected - 1];
    body.replace_range(at..at + edit.old.len(), &edit.new);
    Ok(())
}

pub fn spec_counted_body_bytes(document: &SpecDocument) -> usize {
    document
        .sections
        .iter()
        .filter(|(section, _)| spec_section_key(section) != SPEC_REFIRE_RULINGS_SECTION)
        .map(|(_, body)| body.len())
        .sum()
}

pub fn spec_fold_size_line(document: &SpecDocument) -> String {
    format!(
        "fold: {} of {} bytes",
        format_fold_budget_bytes(spec_counted_body_bytes(document)),
        format_fold_budget_bytes(SPEC_DRAFT_MAX_BYTES),
    )
}

pub fn spec_ruling_budget_failure(before: &SpecDocument, after: &SpecDocument) -> Option<String> {
    let bytes = spec_counted_body_bytes(after);
    if bytes <= SPEC_DRAFT_MAX_BYTES {
        return None;
    }
    let sections = before
        .sections
        .keys()
        .chain(after.sections.keys())
        .collect::<BTreeSet<_>>();
    let mut changes = sections
        .into_iter()
        .filter(|section| spec_section_key(section) != SPEC_REFIRE_RULINGS_SECTION)
        .filter_map(|section| {
            let old = before.sections.get(section);
            let new = after.sections.get(section);
            (old != new).then(|| {
                format!(
                    "| {} | {} | {} |",
                    spec_member_table_cell(section),
                    old.map_or(0, String::len),
                    new.map_or(0, String::len)
                )
            })
        })
        .collect::<Vec<_>>();
    changes.push(format!(
        "| Total | {} | {bytes} |",
        spec_counted_body_bytes(before)
    ));
    Some(format!("{FOLD_OVER_BUDGET} guard: {bytes} counted section-body bytes, {} over the {SPEC_DRAFT_MAX_BYTES} ceiling; cut that much in this refire.\n\n| Section | Before body bytes | After body bytes |\n| --- | ---: | ---: |\n{}", bytes - SPEC_DRAFT_MAX_BYTES, changes.join("\n")))
}

pub fn spec_ruling_room_warning(document: &SpecDocument) -> Option<String> {
    let bytes = spec_counted_body_bytes(document);
    (bytes >= SPEC_DRAFT_MAX_BYTES - SPEC_DRAFT_MAX_BYTES / 20).then(|| format!(
        "Stored fold: {bytes} counted section-body bytes of the {SPEC_DRAFT_MAX_BYTES}-byte ceiling, {} left. A ruling application that adds more than that is refused, so cut text in the same refire (replace-span fences can shorten a passage) when you add.",
        SPEC_DRAFT_MAX_BYTES.saturating_sub(bytes),
    ))
}

/// How much a section may shrink under a ruling without giving the bytes to
/// another section: rewording a clause to match a ruling routinely shortens it
/// a little. Beyond the larger of this and a tenth of the section, the shrink is
/// treated as text the pass lost.
pub const SPEC_RULING_REWORD_SLACK_BYTES: usize = 1_024;

/// The result of checking that the ruling application pass moved text instead of
/// losing it: the sections to store, and the rulings the pass did not apply with
/// the reason for each.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecRulingMoveCheck {
    pub sections: BTreeMap<String, String>,
    not_applied: Vec<(String, String)>,
}

impl SpecRulingMoveCheck {
    /// The reason stored on the `spec_ruling_application` row: every unapplied
    /// ruling with its reason, or `None` when every ruling applied.
    pub fn reason(&self) -> Option<String> {
        (!self.not_applied.is_empty()).then(|| {
            let rulings = self
                .not_applied
                .iter()
                .map(|(id, why)| format!("{id}: {why}"))
                .collect::<Vec<_>>()
                .join("; ");
            format!("rulings not applied: {rulings}")
        })
    }
}

/// Check that the ruling application pass moved text rather than losing it, and
/// undo the rewrites that lost it.
///
/// - A new section a ruling names must exist after the pass; otherwise that
///   ruling is not applied.
/// - A rewritten section that newly refers to such a new section while the
///   section does not exist points at text that is nowhere: it keeps its
///   previous text and the ruling naming the section is not applied.
/// - A section that shrinks by more than the pass added to other sections (past
///   a small rewording slack) lost text: it keeps its previous text and the
///   rulings naming it are not applied.
///
/// `previous` and `next` exclude nothing; the rulings section is skipped here.
pub fn spec_ruling_application_move_check(
    rulings: &str,
    previous: &BTreeMap<String, String>,
    next: &BTreeMap<String, String>,
) -> SpecRulingMoveCheck {
    let is_rulings = |section: &str| spec_section_key(section) == SPEC_REFIRE_RULINGS_SECTION;
    let previous_keys = previous
        .keys()
        .map(|section| spec_section_key(section))
        .collect::<BTreeSet<_>>();
    let next_keys = next
        .keys()
        .map(|section| spec_section_key(section))
        .collect::<BTreeSet<_>>();
    let items = spec_ruling_items(rulings);
    let mut not_applied = Vec::<(String, String)>::new();
    let mut record = |id: &str, why: String| {
        if !not_applied
            .iter()
            .any(|(recorded, reason)| recorded == id && *reason == why)
        {
            not_applied.push((id.to_string(), why));
        }
    };
    // For each ruling, the section names it refers to that the draft did not
    // have (the sections it asks the pass to create).
    let named_new = items
        .iter()
        .map(|item| {
            spec_section_references(&item.text)
                .into_iter()
                .filter(|name| !previous_keys.contains(name))
                .collect::<BTreeSet<_>>()
        })
        .collect::<Vec<_>>();
    let naming = |section_key: &str| -> Vec<&str> {
        items
            .iter()
            .filter(|item| item.text.contains(&format!("`{section_key}`")))
            .map(|item| item.id.as_str())
            .collect()
    };
    for (item, names) in items.iter().zip(&named_new) {
        for name in names.iter().filter(|name| !next_keys.contains(*name)) {
            record(
                &item.id,
                format!("missing_section guard: the new section `{name}` it names was not created"),
            );
        }
    }
    let all_named_new = named_new.iter().flatten().cloned().collect::<BTreeSet<_>>();
    let mut restore = BTreeSet::<String>::new();
    for (section, body) in next.iter().filter(|(section, _)| !is_rulings(section)) {
        let before = previous.get(section);
        if before == Some(body) {
            continue;
        }
        let referenced_before = before
            .map(|text| spec_section_references(text))
            .unwrap_or_default();
        for missing in spec_section_references(body)
            .into_iter()
            .filter(|name| all_named_new.contains(name))
            .filter(|name| !next_keys.contains(name) && !referenced_before.contains(name))
        {
            restore.insert(section.clone());
            for id in naming(&missing) {
                record(
                    id,
                    format!("missing_section guard: `{section}` now refers to the section `{missing}`, which does not exist"),
                );
            }
        }
    }
    // Bytes the pass added to sections, new ones included; a shrink is covered
    // only by growth elsewhere, and each added byte covers one shrink only.
    let growth_of = |section: &str| {
        next.get(section).map_or(0, |body| {
            body.len()
                .saturating_sub(previous.get(section).map_or(0, String::len))
        })
    };
    let mut shrinks = previous
        .iter()
        .filter(|(section, _)| !is_rulings(section))
        .filter_map(|(section, before)| {
            let after = next.get(section)?;
            let shrink = before.len().saturating_sub(after.len());
            let slack = SPEC_RULING_REWORD_SLACK_BYTES.max(before.len() / 10);
            (shrink > slack).then(|| (section.clone(), shrink, slack))
        })
        .collect::<Vec<_>>();
    shrinks.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
    let mut unclaimed_growth = next
        .keys()
        .filter(|section| !is_rulings(section))
        .map(|section| growth_of(section))
        .sum::<usize>();
    for (section, shrink, slack) in shrinks {
        let received = shrink.min(unclaimed_growth);
        unclaimed_growth -= received;
        if shrink - received <= slack {
            continue;
        }
        let why = format!(
            "shrink guard: `{section}` shrank by {shrink} bytes while the pass added only {received} bytes to other sections"
        );
        restore.insert(section.clone());
        let key = spec_section_key(&section);
        let mut ids = naming(&key);
        if ids.is_empty() && key != section {
            ids = naming(&section);
        }
        if ids.is_empty() {
            // No ruling names the section: blame the rulings that move text into
            // a new section, or all of them when none does.
            ids = items
                .iter()
                .zip(&named_new)
                .filter(|(_, names)| !names.is_empty())
                .map(|(item, _)| item.id.as_str())
                .collect();
        }
        if ids.is_empty() {
            ids = items.iter().map(|item| item.id.as_str()).collect();
        }
        for id in ids {
            record(id, why.clone());
        }
    }
    let mut sections = next.clone();
    for section in &restore {
        match previous.get(section) {
            Some(before) => {
                sections.insert(section.clone(), before.clone());
            }
            None => {
                sections.remove(section);
            }
        }
    }
    SpecRulingMoveCheck {
        sections,
        not_applied,
    }
}

/// The dynamic message for the ruling application pass: the reply field list, the
/// rulings, and every rewritable section under its exact emit_section name.
pub fn spec_ruling_application_prompt_for_plan(
    document: &SpecDocument,
    plan: &SpecRulingPlan,
) -> Option<String> {
    spec_ruling_application_rulings(document)?;
    let rulings = &plan.ordinary;
    let owner_context = spec_ruling_items_and_context(
        spec_ruling_application_rulings(document).unwrap_or_default(),
    )
    .1
    .map(|context| {
        format!(
            "\n\nOWNER CONTEXT (the owner's background, verbatim; not a ruling, so it takes no disposition):\n{context}"
        )
    })
    .unwrap_or_default();
    let required_ids = serde_json::to_string(&plan.ordinary_ids).expect("ruling ids serialize");
    let guidance_hint = if plan
        .ordinary_ids
        .iter()
        .any(|id| id == SPEC_UNLABELLED_GUIDANCE_ID)
    {
        format!("\n`{SPEC_UNLABELLED_GUIDANCE_ID}` covers all unlabelled owner guidance below.")
    } else {
        String::new()
    };
    let mechanically_applied = if plan.mechanical_sections.is_empty() {
        String::new()
    } else {
        let sections = plan
            .mechanical_sections
            .iter()
            .map(|(id, sections)| {
                format!(
                    "- {id}: {}",
                    sections.iter().cloned().collect::<Vec<_>>().join(", ")
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        format!("\n\nRULING EDITS ALREADY APPLIED\nBefore this pass, core applied these rulings' section commands to the named sections word for word, and the draft below already contains them. Do not apply them again. A ruling that also appears in the guidance above still needs a disposition for the rest of its text.\n{sections}")
    };
    let candidate = plan.apply(document);
    let reply_fields = spec_aggregator_reply_field_list(document.plan_caps().max_fence_units);
    let draft = candidate
        .sections
        .iter()
        .filter(|(key, _)| spec_section_key(key) != SPEC_REFIRE_RULINGS_SECTION)
        .map(|(section, body)| {
            format!(
                "## {section}\n\n{}{}",
                if plan.replacements.contains_key(section) {
                    "(owner replacement; protected, not writable by emit_section)\n\n"
                } else {
                    ""
                },
                body.trim()
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    let existing = document
        .sections
        .keys()
        .map(|key| spec_section_key(key))
        .collect::<BTreeSet<_>>();
    let new_sections = spec_section_references(&plan.ordinary)
        .into_iter()
        .filter(|key| !existing.contains(key) && key != SPEC_REFIRE_RULINGS_SECTION)
        .collect::<Vec<_>>();
    let new_sections = if new_sections.is_empty() {
        String::new()
    } else {
        format!(
            "\n\nNEW SECTIONS THE RULINGS NAME\nemit_section creates each of these under its exact name; list it in revised_sections like any rewritten section. Text a ruling moves into one of them is emitted there in full, and it is removed from its old section only once it is emitted in the new one: {}",
            new_sections.join(", ")
        )
    };
    Some(format!(
        "{SPEC_RULING_APPLICATION_MARKER}\nSPEC AGGREGATOR REPLY SCHEMA {SPEC_AGGREGATOR_REPLY_SCHEMA_V1}\n{reply_fields}\n\nNEW OWNER GUIDANCE TO APPLY\nRequired ruling_dispositions keys (JSON array): {required_ids}. Return ruling_dispositions entries {{\"ruling\":\"<id>\",\"disposition\":\"applied: <sections and explanation>\"}} or with disposition \"not applied: <reason>\" for exactly these ids. Missing or malformed dispositions are decode errors. Historical rulings remain in force in the source fold, but are not requests for reassessment in this pass.{guidance_hint}\nWhen a ruling settles a question in open_questions, keep the question as it is and add one line under it: `answer: <the decision in one sentence> (R<n>)`. Write the decision only on that line.{owner_context}\n{rulings}{new_sections}{mechanically_applied}\n\nASSEMBLED DRAFT SECTIONS\n{draft}"
    ))
}

pub const SPEC_AGGREGATOR_VOLATILE_BOUNDARY: &str = "---- round-varying ----";

#[cfg(test)]
mod log_content_tests {
    use super::ruling_fallback_log_cause;

    #[test]
    fn the_fallback_line_names_the_attempt_or_the_guard_and_quotes_neither_reason() {
        let guard = "replace_section_occurrence guard: R-1 names `marker words` in `design`";
        assert_eq!(
            ruling_fallback_log_cause(None, guard),
            "replace_section_occurrence guard"
        );
        for (attempt, reason) in [
            (Some("attempt-1"), guard),
            (None, "marker words in front of a guard: x"),
            (None, "marker words"),
        ] {
            let cause = ruling_fallback_log_cause(attempt, reason);
            assert!(!cause.contains("marker"), "{cause}");
        }
        assert_eq!(
            ruling_fallback_log_cause(Some("attempt-1"), guard),
            "attempt attempt-1"
        );
    }
}
