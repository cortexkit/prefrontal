//! Spec merge.

use super::*;
use crate::consult::runtime::review_reseat::account_refused_attempt;
use crate::spec::is_spec_aggregator_merge;
use prefrontal_base::llm_runner_consumer::provider_message::is_runner_resume_refusal;
pub use prefrontal_core::campaign::spec::FOLD_OVER_BUDGET;
use prefrontal_core::consult::SPEC_AGGREGATOR_SUBJECT;

impl CampaignService {
    /// Return the merge tool declaration to the binary manifest and per-send
    /// payload builder without exposing the spec accumulator itself.
    pub fn spec_emit_section_tool_schema() -> Value {
        emit_section_tool_declaration()
            .get("input_schema")
            .cloned()
            .unwrap_or_else(|| json!({}))
    }

    /// Record one tool-carried replacement body for the authoritative merge
    /// attempt associated with a Broca wire session. The final skeleton reply
    /// decides which recorded sections are admissible to the fold.
    pub fn emit_spec_section_for_tool_call(
        &self,
        ports: &dyn CampaignPorts,
        session_id: &str,
        tool_call_id: Option<&str>,
        section_name: &str,
        body: &str,
    ) -> Result<usize, ManagerOpError> {
        let lookup_session = transcript_lookup_session(session_id);
        let attempt = ports
            .store()
            .get_llm_attempt_by_session(lookup_session)
            .map_err(ManagerOpError::store)?
            .or_else(|| {
                if lookup_session != session_id {
                    ports
                        .store()
                        .get_llm_attempt_by_session(session_id)
                        .ok()
                        .flatten()
                } else {
                    None
                }
            })
            .ok_or_else(|| {
                ManagerOpError::invalid("emit_section requires an active spec merge attempt")
            })?;
        // The ruling application pass runs in fanout before a refire's first panel,
        // or in merge before a mint-only refire's generation leg. It is never a
        // round merge, so the round's growth budget does not apply.
        let ruling_application =
            matches!(attempt.phase, ConsultPhase::Fanout | ConsultPhase::Merge)
                && attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT;
        let round_merge =
            is_spec_aggregator_merge(ConsultKind::Spec, attempt.phase, &attempt.subject_key);
        if !round_merge && !ruling_application {
            return Err(ManagerOpError::invalid(format!(
                "emit_section attempt {} is not a spec aggregator merge attempt",
                attempt.attempt_id
            )));
        }
        let tool_call_id = tool_call_id
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| ManagerOpError::invalid("emit_section requires a tool_call_id"))?;
        if round_merge && spec_merge_deadline_continuation_claimed(&attempt) {
            return Err(ManagerOpError::invalid(format!(
                "emit_section refused for section '{section_name}': before an update, this merge was asked for its final reply, so it records no more sections. Reply with only the final JSON object."
            )));
        }
        if round_merge {
            self.enforce_spec_section_growth_budget(ports, &attempt, section_name, body)?;
        }
        // The store owns both liveness and section authorization. A process-local
        // registration would reject valid tool calls after either runtime restarts.
        let record = || {
            ports.store().record_spec_merge_emission(
                &attempt.attempt_id,
                tool_call_id,
                section_name,
                body,
                now_ms(),
            )
        };
        let mut recorded = record();
        if matches!(
            recorded,
            Err(SpecMergeEmissionError::AuthorizationMissing { .. })
        ) {
            // A merge attempt prepared by a binary that predates the durable ledger
            // was sent without stored authorization; its seat is still emitting on
            // this binary. Authorize it from the campaign's own section set once,
            // then record: refusing would lose a whole round to a deploy boundary.
            self.authorize_legacy_spec_merge_attempt(
                ports,
                &attempt.attempt_id,
                &attempt.consult_id,
            )?;
            recorded = record();
        }
        let logical_count = recorded
            .map_err(|error| match error {
                SpecMergeEmissionError::BudgetExceeded { attempted, budget } => ManagerOpError {
                    code: "aggregator_tool_budget_exhausted",
                    message: format!(
                        "spec aggregator emit_section tool budget exceeded: attempted {attempted} calls, budget is {budget}; partial fold is preserved and the merge is parked loudly"
                    ),
                },
                SpecMergeEmissionError::Store(message) => ManagerOpError::store(message),
                error => ManagerOpError::invalid(error.to_string()),
            })?;
        Ok(logical_count)
    }

    /// Refuse one emit_section call whose body is larger than its section's
    /// byte budget for the round. Nothing is recorded, so the aggregator can
    /// consolidate the body and call again inside the same merge instead of the
    /// whole merge being re-asked once the fold is over the ceiling. The budget
    /// is the one stated in the merge prompt, computed from the stored fold, plus
    /// what this merge already cut from other sections: in a nearly full fold a
    /// section that must answer findings has no other way to grow.
    ///
    /// Refusals are bounded per section per merge attempt. A model trimming a
    /// few hundred bytes per retry re-sent one 35 KB section thirty times and
    /// ran the merge out of time, so the first two refusals name the cut still
    /// needed, and a third over-budget body closes the section for the attempt:
    /// every later call for it is refused with `section_budget_exhausted` and
    /// the section keeps the text it has.
    pub fn enforce_spec_section_growth_budget(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        section_name: &str,
        body: &str,
    ) -> Result<(), ManagerOpError> {
        let Some(campaign) = ports
            .store()
            .get_campaign(&attempt.consult_id)
            .map_err(ManagerOpError::store)?
        else {
            // With no campaign there is no fold to budget against; skip the
            // check and let the store reject the emission when it is recorded.
            return Ok(());
        };
        let document = match serde_json::from_str::<SpecDocument>(&campaign.spec_document_json) {
            Ok(document) => document,
            Err(error) => {
                // Skip the per-section check; the final reply is still checked
                // against the whole fold's byte ceiling.
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] spec merge attempt {} has an unreadable fold ({}); emit_section section budget not applied",
                    attempt.attempt_id,
                    prefrontal_core::json_error_place(&error)
                );
                return Ok(());
            }
        };
        let Some(budget) = spec_merge_section_byte_budget(&document.sections, section_name) else {
            return Ok(());
        };
        let key = spec_section_key(section_name);
        let prior_refusals = spec_merge_section_refusals(attempt, &key);
        if prior_refusals >= SPEC_SECTION_BUDGET_REFUSAL_LIMIT {
            return Err(spec_section_budget_exhausted(section_name));
        }
        if body.len() <= budget {
            return Ok(());
        }
        let budget = budget.saturating_add(self.bytes_cut_from_other_sections(
            ports,
            &attempt.attempt_id,
            &document.sections,
            &key,
        )?);
        if body.len() <= budget {
            return Ok(());
        }
        let refusals = match ports
            .store()
            .record_spec_merge_section_refusal(&attempt.attempt_id, &key)
        {
            Ok(refusals) => refusals,
            Err(error) => {
                // Without a durable count the refusal still stands; it is counted
                // from what the attempt row already held.
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: spec merge attempt {} could not count a section budget refusal for '{key}': {error}",
                    attempt.attempt_id
                );
                prior_refusals.saturating_add(1)
            }
        };
        if refusals >= SPEC_SECTION_BUDGET_REFUSAL_LIMIT {
            return Err(spec_section_budget_exhausted(section_name));
        }
        let current = document
            .sections
            .iter()
            .find(|(name, _)| spec_section_key(name) == key)
            .map_or(0, |(_, body)| body.len());
        Err(spec_section_over_budget(
            section_name,
            current,
            body.len(),
            budget,
            refusals,
        ))
    }

    /// By how much the bodies recorded in this merge are shorter than the text that they
    /// replace, without the section `key`. The last body of a section counts.
    fn bytes_cut_from_other_sections(
        &self,
        ports: &dyn CampaignPorts,
        attempt_id: &str,
        sections: &BTreeMap<String, String>,
        key: &str,
    ) -> Result<usize, ManagerOpError> {
        let recorded = ports
            .store()
            .list_spec_merge_emissions(attempt_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let new_sizes: BTreeMap<_, _> = recorded
            .iter()
            .map(|record| (spec_section_key(&record.section_name), record.body.len()))
            .collect();
        Ok(spec_counted_section_sizes(sections)
            .iter()
            .filter(|(section, _)| section.as_str() != key)
            .filter_map(|(section, bytes)| bytes.checked_sub(*new_sizes.get(section)?))
            .sum())
    }

    /// Backfill section authorization for a sent merge attempt that predates the
    /// durable emission ledger, using every section the campaign document knows.
    pub fn authorize_legacy_spec_merge_attempt(
        &self,
        ports: &dyn CampaignPorts,
        attempt_id: &str,
        consult_id: &str,
    ) -> Result<(), ManagerOpError> {
        let campaign = ports
            .store()
            .get_campaign(consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::corrupt(format!(
                    "emit_section attempt {attempt_id} has no campaign {consult_id}"
                ))
            })?;
        let document = stored_spec_document(&campaign)?;
        let known_sections = document.sections.keys().cloned().collect::<Vec<_>>();
        if known_sections.is_empty() {
            return Err(ManagerOpError::corrupt(format!(
                "emit_section attempt {attempt_id} predates the ledger and its campaign has no sections to authorize"
            )));
        }
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] spec merge attempt {attempt_id} predates the durable emission ledger; authorizing {} campaign sections",
            known_sections.len()
        );
        ports
            .store()
            .authorize_spec_merge_attempt(
                attempt_id,
                &known_sections,
                emit_section_tool_budget(known_sections.len()),
            )
            .map_err(|error| match error {
                SpecMergeEmissionError::Store(message) => ManagerOpError::store(message),
                error => ManagerOpError::invalid(error.to_string()),
            })
    }

    pub fn load_spec_merge_emission_snapshot(
        &self,
        ports: &dyn CampaignPorts,
        attempt_id: &str,
    ) -> Result<SpecMergeEmissionSnapshot, ManagerOpError> {
        let (records, budget) = ports
            .store()
            .load_spec_merge_emission_ledger(attempt_id)
            .map_err(ManagerOpError::store)?;
        Ok(SpecMergeEmissionSnapshot::from_durable(records, budget))
    }

    /// The rejected merge attempt a chair_supply id correction answers, when
    /// `attempt` is such a correction: a later attempt of the same merge subject
    /// after a predecessor refused with the chair_supply-only re-ask code. A
    /// correction that was itself unusable is skipped over, so its retry still
    /// answers the original merge.
    pub fn spec_chair_supply_correction_predecessor(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        if !is_spec_aggregator_merge(ConsultKind::Spec, attempt.phase, &attempt.subject_key) {
            return Ok(None);
        }
        let mut attempt_n = attempt.attempt_n - 1;
        while attempt_n >= 1 {
            let predecessor_id = consult_attempt_id(
                &attempt.consult_id,
                attempt.phase,
                attempt.round,
                &attempt.subject_key,
                attempt_n,
            );
            let Some(predecessor) = ports
                .store()
                .get_llm_attempt(&predecessor_id)
                .map_err(ManagerOpError::store)?
            else {
                return Ok(None);
            };
            match attempt_error_code(&predecessor).as_deref() {
                Some(SPEC_CHAIR_SUPPLY_REASK_CODE) => return Ok(Some(predecessor)),
                Some(SPEC_CHAIR_SUPPLY_CORRECTION_INVALID_CODE) => attempt_n -= 1,
                _ => return Ok(None),
            }
        }
        Ok(None)
    }

    /// Give a round merge whose final reply is not one JSON object a second chance in
    /// its own Broca session, instead of re-running the whole merge as a new attempt.
    ///
    /// Returns true when the attempt must stay in flight: the continuation was just
    /// sent, or it was sent earlier and its answer has not arrived yet. Returns false
    /// when the caller should harvest the reply as usual, which covers every reply
    /// this does not apply to, a continuation's own answer (decoded by the same
    /// strict decoder, so a second malformed reply falls back to a new attempt), and
    /// a continuation that could not be sent.
    ///
    /// The continuation applies when the attempt's emitted sections are in the
    /// ledger and either the decoder refused the reply as not one JSON object, Broca
    /// reported the merge's submit_result input as failing the reply schema
    /// (the runner reports `invalid_submission` without providing a usable object). The recorded sections stay
    /// keyed to this attempt, so the corrected reply folds with them. The send omits
    /// `tools` and `system`, preserving the session's frozen tool surface and cached
    /// prompt prefix. At most one continuation is claimed per attempt, durably.
    #[allow(clippy::too_many_arguments)]
    pub async fn continue_malformed_spec_merge_reply(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        root: &Path,
        consumer: Option<&LlmRunnerConsumer>,
        messages: Option<&[CanonicalMessage]>,
        text: Option<&str>,
        invalid_submission: Option<&str>,
        run_state: Option<LlmRunnerLineageRunState>,
        scripted: bool,
        now: i64,
    ) -> bool {
        if !is_spec_aggregator_merge(ConsultKind::Spec, attempt.phase, &attempt.subject_key) {
            return false;
        }
        if attempt.state != LlmAttemptState::Sent {
            return false;
        }
        // A continuation still being answered stays in flight even when its probe
        // schedule cannot be pushed out: harvesting now would fail the merge and
        // drop its recorded sections. The failed write is reported by name, and
        // the consult drive loop ends its pass on a row it could not move, so the
        // attempt is probed again on the next recovery pass rather than at once.
        let keep_waiting = |attempt: &LlmAttemptRecord| {
            attempt_write_applied(
                &attempt.attempt_id,
                "refresh_llm_attempt",
                ports.store().refresh_llm_attempt(
                    &attempt.attempt_id,
                    now.saturating_add(1_000),
                    now,
                ),
            );
            true
        };
        if spec_merge_reply_continuation_claimed(attempt) {
            return messages.map_or_else(
                || !prefrontal_base::llm_runner_consumer::run_state_has_ended(run_state),
                spec_merge_reply_continuation_pending,
            ) && keep_waiting(attempt);
        }
        let text = text.filter(|text| !text.trim().is_empty());
        let parse_error = match (invalid_submission, text.map(decode_spec_merge_reply_json)) {
            // A submitted value Broca found outside the schema is re-asked whether or
            // not its JSON would decode.
            (Some(validation_failure), _) => validation_failure.to_string(),
            (_, Some(Ok(_))) => return false,
            (_, Some(Err(error))) => error.to_string(),
            (_, None) => return false,
        };
        // A chair_supply correction replies with an id list, not a merge reply; its
        // malformed replies stay with the correction's own refusal handling.
        if !matches!(
            self.spec_chair_supply_correction_predecessor(ports, attempt),
            Ok(None)
        ) {
            return false;
        }
        if !ports
            .store()
            .has_spec_merge_emissions(&attempt.attempt_id)
            .unwrap_or(false)
        {
            return false;
        }
        let frozen = ports
            .store()
            .get_llm_attempt_payload(&attempt.attempt_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| attempt.send_payload_json.clone());
        // A merge sent with its reply schema is asked for one submit_result call.
        let structured = serde_json::from_str::<Value>(&frozen).is_ok_and(|frozen| {
            frozen
                .get(prefrontal_base::structured_output::SEND_FIELD)
                .is_some()
        });
        let send_id = format!("{}-reply-continuation", attempt.send_id);
        let prompt = spec_merge_reply_continuation_prompt(
            &parse_error,
            structured,
            invalid_submission.is_some(),
        );
        // Apply the same provider-default temperature policy as the first send.
        let mut continuation_attempt = attempt.clone();
        continuation_attempt.send_payload_json = frozen;
        let Ok(frozen) = self.consult_send_payload_for_dispatch(&continuation_attempt) else {
            return false;
        };
        let Some(payload) = serde_json::from_str::<Value>(&frozen)
            .ok()
            .map(|frozen| spec_merge_reply_continuation_payload(&frozen, prompt))
        else {
            return false;
        };
        let request = match prefrontal_base::llm_runner_consumer::inherited_send_request(
            &attempt.session_id,
            &send_id,
            payload.clone(),
        ) {
            Ok(request) => request,
            Err(_) => return false,
        };
        let scope = if !scripted {
            match self.consult_attempt_scope_ready(ports, root, attempt).await {
                Ok(scope) => scope,
                Err(_) => return false,
            }
        } else {
            None
        };
        let request = if !scripted {
            let Some(consumer) = consumer else {
                return false;
            };
            match consumer
                .prepare_raw_send_in(root, &attempt.session_id, scope.as_ref(), request)
                .await
            {
                Ok(request) => request,
                Err(_) => return false,
            }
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
            "attemptId": attempt.attempt_id,
            "sendId": send_id,
            "parseError": parse_error,
            "cause": "malformed_reply",
            "claimedAt": now,
            "continuationSeq": consult_active_turn_marker(attempt).map(|(_,marker)|marker["continuationSeq"].as_u64().unwrap_or(0)+1).unwrap_or(1),
            "request": recorded,
        })
        .to_string();
        let claimed = ports.store().claim_spec_merge_reply_continuation(
            &attempt.attempt_id,
            SPEC_MERGE_REPLY_CONTINUATION_KEY,
            &marker,
            now.saturating_add(1_000),
        );
        if !matches!(claimed, Ok(true)) {
            return false;
        }
        let sent = if scripted {
            record_spec_merge_reply_continuation_for_test(&attempt.session_id, &send_id, payload)
        } else if let Some(consumer) = consumer {
            match tokio::time::timeout(
                Duration::from_secs(10),
                consumer.send_recorded(root, &attempt.session_id, &recorded),
            )
            .await
            {
                Ok(Ok(response)) => ports
                    .store()
                    .record_spec_merge_continuation_receipt(
                        &attempt.attempt_id,
                        SPEC_MERGE_REPLY_CONTINUATION_KEY,
                        &send_id,
                        &serde_json::to_string(&response).expect("send receipt serializes"),
                    )
                    .map(|_| ())
                    .map_err(|error| error.to_string()),
                Ok(Err(
                    error
                    @ prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::RunPaused(
                        _,
                    ),
                )) => {
                    let _ = ports.store().reject_llm_attempt_reply(
                        &attempt.attempt_id,
                        &llm_runner_error_value(&error).to_string(),
                        text,
                        now,
                    );
                    return false;
                }
                Ok(Err(error)) => {
                    if error.is_final_send_unknown() {
                        self.end_unknown_seat(ports, attempt, now);
                        return true;
                    }
                    if self.settle_continuation_account_refusal(ports, attempt, &error, now) {
                        return true;
                    }
                    if let Ok(Some(refusal)) = consumer
                        .known_send_refusal(root, &attempt.session_id, &send_id)
                        .await
                    {
                        let receipt =
                            prefrontal_base::llm_runner_consumer::LlmRunnerSendResponse::NotDelivered {
                                reason: refusal["code"]
                                    .as_str()
                                    .unwrap_or("send_refused")
                                    .to_owned(),
                            };
                        let _ = ports.store().record_spec_merge_continuation_receipt(
                            &attempt.attempt_id,
                            SPEC_MERGE_REPLY_CONTINUATION_KEY,
                            &send_id,
                            &serde_json::to_string(&receipt).expect("send receipt serializes"),
                        );
                    }
                    Err(error.to_string())
                }
                Err(_) => Err("session.send timed out".to_string()),
            }
        } else {
            Err("no Broca consumer".to_string())
        };
        match sent {
            Ok(()) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] spec merge {} final reply was not one JSON object; asked for the JSON alone in the same session",
                    attempt.attempt_id
                );
                true
            }
            // The durable claim is kept, so no later harvest retries the send: the
            // caller refuses the reply as usual and the merge runs as a new attempt.
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: spec merge {} reply continuation send failed: {error}",
                    attempt.attempt_id
                );
                false
            }
        }
    }

    pub fn settle_spec_mint_only_generation(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        attempt: &LlmAttemptRecord,
        result: Value,
        now: i64,
    ) -> Result<bool, ManagerOpError> {
        let campaign = self.ensure_campaign_lease(ports, &snapshot.consult.consult_id, now)?;
        let result = if result.is_object() {
            result
        } else {
            json!({
                "slice_plan": Value::Null,
                "mint_only_generation_error": "aggregator result was not an object"
            })
        };
        let outcome =
            ports
                .store()
                .settle_spec_mint_only_aggregator(&SettleSpecMintOnlyAggregatorInput {
                    campaign_id: campaign.campaign_id,
                    expected_generation: campaign.lease_generation,
                    expected_phase_epoch: snapshot.consult.phase_epoch,
                    aggregator_attempt_id: attempt.attempt_id.clone(),
                    result_json: result.to_string(),
                    now,
                })?;
        Ok(matches!(
            outcome,
            MutationOutcome::Applied | MutationOutcome::ExistingIdentical
        ))
    }

    pub async fn spec_drive_mint_only_merge_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let attempts = phase_attempts(snapshot, ConsultPhase::Merge)
            .into_iter()
            .filter(|attempt| attempt.subject_key == SPEC_MINT_ONLY_AGGREGATOR_SUBJECT)
            .collect::<Vec<_>>();
        let Some(attempt) = attempts.last().copied() else {
            self.prepare_spec_mint_only_attempt(ports.clone(), snapshot, None)
                .await?;
            return Ok(false);
        };
        if self
            .recover_chair_spend(ports.as_ref(), snapshot, attempt, CompletionKind::FinalText)
            .await?
        {
            return Ok(false);
        }
        match attempt.state {
            LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling => {
                Ok(false)
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead => {
                if let Some(chair) = self
                    .retry_chair_after_billing(
                        ports.as_ref(),
                        &snapshot.consult,
                        &attempts,
                        attempt,
                        CompletionKind::FinalText,
                    )
                    .await?
                {
                    self.prepare_spec_mint_only_attempt(ports.clone(), snapshot, Some(chair))
                        .await?;
                    return Ok(false);
                }
                self.settle_spec_mint_only_generation(
                    ports.as_ref(),
                    snapshot,
                    attempt,
                    json!({
                        "slice_plan": Value::Null,
                        "mint_only_generation_error": "the only aggregator leg produced no usable reply"
                    }),
                    now_ms(),
                )
            }
            LlmAttemptState::Canceled => Err(ManagerOpError::invalid(
                "mint-only aggregator was canceled by campaign terminalization",
            )),
            LlmAttemptState::Replied => self.park_spec_merge_exhausted(
                ports.as_ref(),
                snapshot,
                attempt,
                "the mint-only aggregator replied, but its candidate did not advance the campaign",
            ),
            LlmAttemptState::Superseded => Ok(true),
        }
    }

    pub async fn spec_runtime_spec_drive_merge_seam(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let _campaign =
            self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
        if self.ask_spec_leg_again(ports.as_ref(), snapshot, ConsultPhase::Merge)? {
            return Ok(false);
        }
        if spec_is_mint_only_refire(&snapshot.consult) {
            match self
                .drive_spec_mint_only_ruling_application(ports.clone(), snapshot)
                .await?
            {
                MintOnlyRulingPass::Holding => return Ok(false),
                MintOnlyRulingPass::Proceed => {}
                MintOnlyRulingPass::Failed(reason) => {
                    let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
                    self.park_spec_ruling_application(
                        ports.as_ref(),
                        snapshot,
                        &folder.path,
                        &reason,
                    )?;
                    return self
                        .end_spec_ruling_park_with_no_way_forward(
                            ports.as_ref(),
                            snapshot,
                            CampaignPhase::Merge,
                        )
                        .await;
                }
            }
            return self
                .spec_drive_mint_only_merge_seam(ports.clone(), snapshot)
                .await;
        }
        let attempts = snapshot
            .attempts
            .iter()
            .filter(|attempt| {
                attempt.round == snapshot.consult.round
                    && is_spec_aggregator_merge(
                        snapshot.consult.kind,
                        attempt.phase,
                        &attempt.subject_key,
                    )
            })
            .collect::<Vec<_>>();
        let Some(attempt) = attempts.last().copied() else {
            self.prepare_spec_merge_attempt(ports.clone(), snapshot)
                .await?;
            return Ok(false);
        };
        if self
            .recover_chair_spend(
                ports.as_ref(),
                snapshot,
                attempt,
                CompletionKind::SubmitTool,
            )
            .await?
        {
            return Ok(false);
        }
        match attempt.state {
            LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling => {
                Ok(false)
            }
            LlmAttemptState::Canceled => Err(ManagerOpError::invalid(
                "spec merge attempt was canceled by its parent's terminalization".to_string(),
            )),
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if crate::consult::runtime::spend_recovery::spending_declined(attempt) =>
            {
                self.park_spec_merge_exhausted(ports.as_ref(), snapshot, attempt, "the person didn't allow what the merge costs, so ask the person before you resume it")
            }
            // Older harvests recorded the runner's resume refusal as a failed
            // provider request. Recover those rows without changing the model.
            LlmAttemptState::Failed
                if attempt
                    .error_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .is_some_and(|error| is_runner_resume_refusal(&error)) =>
            {
                let now = now_ms();
                Ok(self
                    .create_same_strike_replacement(
                        ports.as_ref(),
                        &snapshot.consult,
                        attempt,
                        attempt.error_json.as_deref().unwrap_or("{}"),
                        now,
                        Some(now),
                    )?
                    .is_some())
            }
            // Both exhausted arms below leave the campaign in MERGE with nothing in
            // flight. Returning an error there only made every drive pass re-log a
            // warning until an in-memory strike counter (reset by every restart)
            // happened to terminalize it, while refire refused the campaign as not
            // parked. They park the campaign for its owner instead.
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if crate::consult::runtime::consult_send_is_final_unknown(attempt) =>
            {
                self.park_spec_merge_exhausted(ports.as_ref(), snapshot, attempt,
                    prefrontal_base::llm_runner_consumer::SEND_OUTCOME_UNKNOWN)
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if attempt_error_code(attempt).as_deref()
                    == Some("aggregator_tool_budget_exhausted") =>
            {
                let reason = format!(
                    "spec aggregator tool budget exhausted; partial fold was preserved: {}",
                    spec_merge_last_attempt_error(attempt)
                );
                self.park_spec_merge_exhausted(ports.as_ref(), snapshot, attempt, &reason)
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if attempt_error_code(attempt).as_deref() == Some(prefrontal_base::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED) =>
            {
                self.park_spec_merge_exhausted(ports.as_ref(), snapshot, attempt,
                    prefrontal_base::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED)
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if attempt.attempt_n == 1
                    && attempt_error_code(attempt).as_deref() == Some(FOLD_OVER_BUDGET) =>
            {
                self.create_spec_fold_budget_successor(ports.as_ref(), &snapshot.consult, attempt)?;
                Ok(true)
            }
            // A safety refusal or permanent provider request error cannot succeed
            // against the same frozen input. Fall back once to another panel model.
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if crate::consult::runtime::attempt_billing_exhausted(attempt)
                    || account_refused_attempt(attempt.error_json.as_deref())
                    || prefrontal_base::worker_liveness::attempt_error_is_provider_refused(
                        attempt.error_json.as_deref(),
                    )
                    || spec_merge_request_is_permanently_refused(attempt.error_json.as_deref())
                    || (attempt_error_code(attempt).as_deref()
                        == Some("output_exhausted_without_answer")
                        && !output_exhaustion_allows_step_down(attempt)) =>
            {
                self.spec_merge_after_provider_refusal(ports.clone(), snapshot, &attempts, attempt)
                    .await
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead
                if attempt.attempt_n < 3
                    || attempt_error_code(attempt).as_deref()
                        == Some("output_exhausted_without_answer") =>
            {
                self.create_consult_successor(ports.as_ref(), &snapshot.consult, attempt)?;
                Ok(true)
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead => {
                let reason = format!(
                    "spec merge aggregator exhausted its retry ladder: {}",
                    spec_merge_last_attempt_error(attempt)
                );
                // Preserve the store error category so the drive can distinguish
                // a repeatable constraint refusal from a transient store error.
                let error = if attempt_error_code(attempt).as_deref()
                    == Some("aggregator_round_write_failed")
                {
                    ManagerOpError::store(reason)
                } else {
                    ManagerOpError::invalid(reason)
                };
                if classify_drive_failure_for_kind(ConsultKind::Spec, error.code, &error.message)
                    != DriveFailureClass::Transient
                {
                    return Err(error);
                }
                self.park_spec_merge_exhausted(ports.as_ref(), snapshot, attempt, &error.message)
            }
            LlmAttemptState::Replied => self.park_spec_merge_exhausted(
                ports.as_ref(),
                snapshot,
                attempt,
                "the round aggregator replied, but its fold did not advance the campaign",
            ),
            LlmAttemptState::Superseded => Ok(true),
        }
    }

    /// Move a round merge whose provider refused its input to one other model: the first
    /// seated panel member whose route no merge attempt of this round has used. There is
    /// one such fallback per round. An operator's synthesizer pin names the only model the
    /// merge may run on, so a pinned merge has none. Without a fallback the merge fails the
    /// way an exhausted merge ladder does, with the refusal named.
    pub async fn spec_merge_after_provider_refusal(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        round_attempts: &[&LlmAttemptRecord],
        refused: &LlmAttemptRecord,
    ) -> Result<bool, ManagerOpError> {
        let refusals = round_attempts
            .iter()
            .filter(|attempt| {
                prefrontal_base::worker_liveness::attempt_error_is_provider_refused(
                    attempt.error_json.as_deref(),
                ) || spec_merge_request_is_permanently_refused(attempt.error_json.as_deref())
                    || (attempt_error_code(attempt).as_deref()
                        == Some("output_exhausted_without_answer")
                        && !output_exhaustion_allows_step_down(attempt))
            })
            .count();
        let round_zero = self.consult_round_zero(ports.as_ref(), &snapshot.consult.consult_id)?;
        let pinned = consult_synthesizer_pin(&snapshot.consult, round_zero.as_ref()).is_some()
            || crate::consult::runtime::recovered_chair_pin(snapshot).is_some();
        // An account refusal isn't a rejection of the model's input. Retry
        // the same model through another login, even for an inherited seat.
        let account_refused = crate::consult::runtime::attempt_billing_exhausted(refused)
            || account_refused_attempt(refused.error_json.as_deref());
        if account_refused {
            if let Some(chair) = self
                .reselect_chair_after_account_refusal(
                    ports.as_ref(),
                    &snapshot.consult,
                    round_zero.as_ref(),
                    round_attempts,
                    refused,
                )
                .await?
            {
                self.prepare_spec_aggregator_leg_seated(
                    ports.clone(),
                    snapshot,
                    SpecAggregatorLeg::RoundMerge,
                    AggregatorSeat::Chair(chair),
                    refused.attempt_n + 1,
                )
                .await?;
                return Ok(true);
            }
        }
        let used_routes = round_attempts
            .iter()
            .filter_map(|attempt| frozen_attempt_route_key(attempt))
            .collect::<BTreeSet<_>>();
        let fallback = if pinned || account_refused || refusals > 1 {
            None
        } else {
            snapshot
                .panel_round
                .as_ref()
                .and_then(|panel| {
                    serde_json::from_str::<Vec<Option<PanelMember>>>(&panel.panel_json).ok()
                })
                .unwrap_or_default()
                .into_iter()
                .flatten()
                .find(|member| !used_routes.contains(&member.route_key))
        };
        if let Some(member) = fallback {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] spec {} round {}: merge {} refused by its provider; falling back once to {}",
                snapshot.consult.consult_id,
                snapshot.consult.round,
                refused.attempt_id,
                member.route_key
            );
            self.prepare_spec_aggregator_leg_on(
                ports.clone(),
                snapshot,
                SpecAggregatorLeg::RoundMerge,
                Some(&member),
                refused.attempt_n + 1,
            )
            .await?;
            return Ok(true);
        }
        let why = if pinned {
            "the synthesizer pin allows no other model"
        } else if account_refused {
            "no other account can run the same model"
        } else if refusals > 1 {
            "its one fallback model refused the input too"
        } else {
            "no other panel model is available to fall back to"
        };
        let failure =
            if attempt_error_code(refused).as_deref() == Some("output_exhausted_without_answer") {
                "exhausted output without an answer"
            } else {
                "was refused by its provider"
            };
        let reason = format!(
            "spec merge aggregator {failure} and {why}: {}",
            spec_merge_last_attempt_error(refused)
        );
        if classify_drive_failure_for_kind(ConsultKind::Spec, "invalid_request", &reason)
            != DriveFailureClass::Transient
        {
            return Err(ManagerOpError::invalid(reason));
        }
        self.park_spec_merge_exhausted(ports.as_ref(), snapshot, refused, &reason)
    }

    /// Park a spec campaign whose merge aggregator can make no further progress,
    /// holding it at MERGE behind an owner ask the way a citation-refused mint holds
    /// at MINT. The ask records the reason (naming the last attempt's error) and is
    /// the durable park marker that refire admission and the store's parked-campaign
    /// predicate read. The parked-campaign notice is enqueued only in the pass that
    /// records the ask, so later drive passes over the parked campaign are silent.
    pub fn park_spec_merge_exhausted(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        attempt: &LlmAttemptRecord,
        reason: &str,
    ) -> Result<bool, ManagerOpError> {
        let campaign_id = &snapshot.consult.consult_id;
        let ask_id = spec_merge_exhausted_park_ask_id(campaign_id);
        if AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            return Ok(false);
        }
        let now = now_ms();
        let refire = render_spec_refire_command(campaign_id);
        AskStore::record(
            ports.store().as_ref(),
            &RecordAskInput {
                request_id: Some(ask_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: campaign_id.clone(),
                task_id: Some(campaign_id.clone()),
                parent_session_id: snapshot.consult.caller_session.clone(),
                owner_instance_id: Some("broca".to_string()),
                question: format!(
                    "SPEC! {} merge_exhausted\nCampaign {campaign_id} is parked at merge round {}: {reason}. Last attempt: {}. The folds of earlier rounds are intact. Resume with {refire}.",
                    short_consult_id(campaign_id),
                    snapshot.consult.round,
                    attempt.attempt_id,
                ),
                context: Some(reason.to_string()),
                why_it_matters: Some(
                    "Nothing is in flight and the campaign will not advance on its own; only a refire resumes it."
                        .to_string(),
                ),
                reversibility: Some(0.9),
                scope: Some("spec merge aggregator exhaustion".to_string()),
                material_damage: Some(false),
                refs: Some(vec![format!("campaign:{campaign_id}")]),
                default_decision: Some("keep parked".to_string()),
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.0,
                }),
                options: Some(vec![
                    AskOption {
                        label: "refire".to_string(),
                        description: Some(format!(
                            "Run {refire} once the cause above has cleared."
                        )),
                        tradeoff: None,
                        recommended: Some(true),
                    },
                    AskOption {
                        label: "keep parked".to_string(),
                        description: Some(
                            "Leave the campaign parked until you refire or cancel it.".to_string(),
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
        // Recording the ask also records its initial caller reminder atomically.
        eprintln!("[{PREFRONTAL_MODULE_ID}] spec campaign {campaign_id} parked at merge after attempt {}; the ask names the reason", attempt.attempt_id);
        Ok(false)
    }

    pub async fn prepare_spec_merge_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        self.prepare_spec_aggregator_leg(ports.clone(), snapshot, SpecAggregatorLeg::RoundMerge)
            .await
    }

    /// The read tools and pinned checkout for one round merge, or None when the merge
    /// must run without reads. A merge without reads is what every merge was before
    /// the tools existed, so an unavailable catalog or checkout degrades to that rather
    /// than stalling the campaign. The catalog is read first so a host without AFT
    /// never materializes a checkout. Reads are never pointed at the live working
    /// tree: a consult with no pinned commit gets no read tools.
    pub async fn spec_merge_repository_reads(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Option<SpecMergeReads> {
        let warn = |reason: String| {
            eprintln!(
                "[spec] WARN: merge for {} runs without repository reads: {reason}",
                consult.consult_id
            );
        };
        #[cfg(any(test, feature = "test-support"))]
        let scripted = if prefrontal_base::test_mode::active() {
            Some(
                crate::spec::spec_merge_catalog_for_test()
                    .ok_or_else(|| ManagerOpError::executor("no test AFT catalog")),
            )
        } else {
            None
        };
        #[cfg(not(any(test, feature = "test-support")))]
        let scripted = None;
        let catalog = if let Some(scripted) = scripted {
            scripted
        } else {
            self.aft_tool_catalog(Path::new(&consult.caller_directory))
                .await
                .map(|catalog| catalog.tools)
        };
        let tools = match catalog {
            Ok(catalog) => spec_merge_read_tool_declarations(&catalog),
            Err(error) => {
                warn(format!("AFT catalog unreadable: {}", error.message));
                return None;
            }
        };
        if !tools.iter().any(|tool| tool["name"] == json!("read")) {
            warn("the AFT catalog advertises no read tool".to_string());
            return None;
        }
        let checkout = match self.evidence_read_root(ports, consult).await {
            Ok(checkout) => checkout,
            Err(error) => {
                warn(format!("pinned checkout unavailable: {}", error.message));
                return None;
            }
        };
        if checkout == Path::new(&consult.repository_root()) {
            warn("the consult has no pinned evidence commit".to_string());
            return None;
        }
        let commit = match git_head_for_directory(&checkout) {
            Ok(commit) => commit,
            Err(error) => {
                warn(format!(
                    "pinned checkout has no readable HEAD: {}",
                    error.message
                ));
                return None;
            }
        };
        Some(SpecMergeReads {
            checkout,
            commit,
            tools,
        })
    }

    /// Prepare one aggregator leg that writes section bodies through emit_section.
    /// Both legs share the seat (synthesizer pin or the panel's first member), the
    /// campaign-pinned aggregator material, and the durable section authorization;
    /// they differ in prompt, phase, subject, and which sections may be written.
    pub async fn prepare_spec_aggregator_leg(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        leg: SpecAggregatorLeg,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        self.prepare_spec_aggregator_leg_on(ports.clone(), snapshot, leg, None, 1)
            .await
    }

    /// Prepare an aggregator leg as attempt `attempt_n`. `seat` overrides the aggregator
    /// seat (and the synthesizer pin): a merge whose provider refused the input moves to
    /// another panel member's model, rendered fresh for that model.
    pub async fn prepare_spec_aggregator_leg_on(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        leg: SpecAggregatorLeg,
        seat: Option<&PanelMember>,
        attempt_n: i64,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        let seat = match seat {
            Some(member) => AggregatorSeat::Member(member),
            None => AggregatorSeat::FrozenChair,
        };
        self.prepare_spec_aggregator_leg_seated(ports, snapshot, leg, seat, attempt_n)
            .await
    }

    pub(super) async fn prepare_spec_aggregator_leg_seated(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        leg: SpecAggregatorLeg,
        seat: AggregatorSeat<'_>,
        attempt_n: i64,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        let panel = snapshot
            .panel_round
            .as_ref()
            .ok_or_else(|| ManagerOpError::corrupt("spec merge has no panel"))?;
        let members: Vec<Option<PanelMember>> = serde_json::from_str(&panel.panel_json)
            .map_err(|error| ManagerOpError::corrupt(format!("spec merge panel: {error}")))?;
        let aggregator = match &seat {
            AggregatorSeat::Member(seat) => (*seat).clone(),
            AggregatorSeat::FrozenChair | AggregatorSeat::Chair(_) => members
                .into_iter()
                .flatten()
                .next()
                .ok_or_else(|| ManagerOpError::corrupt("spec merge has no aggregator route"))?,
        };
        let campaign =
            self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
        let document = serde_json::from_str::<SpecDocument>(&campaign.spec_document_json).map_err(
            |error| {
                ManagerOpError::corrupt(format!(
                    "spec merge section authorization cannot read the folded document: {error}"
                ))
            },
        )?;
        // Only the round merge reads the repository: the ruling application pass
        // applies rulings the chair already settled and has no findings to check.
        let merge_reads = if leg == SpecAggregatorLeg::RoundMerge {
            self.spec_merge_repository_reads(ports.as_ref(), &snapshot.consult)
                .await
        } else {
            None
        };
        let (prompt, known_sections, phase, subject_key) = match leg {
            SpecAggregatorLeg::RoundMerge => {
                let rounds = ports
                    .store()
                    .list_spec_rounds(&campaign.campaign_id)
                    .map_err(ManagerOpError::store)?;
                let previous_round = (snapshot.consult.round > 0)
                    .then(|| {
                        rounds
                            .iter()
                            .find(|round| round.round == snapshot.consult.round - 1)
                    })
                    .flatten();
                let decisions = ports
                    .store()
                    .list_spec_decisions(&campaign.campaign_id)
                    .map_err(ManagerOpError::store)?;
                let trajectory = (snapshot.consult.round > 0)
                    .then(|| {
                        decisions.iter().rev().find(|decision| {
                            decision.kind == SpecDecisionKind::Assessment
                                && decision.round_index < snapshot.consult.round
                        })
                    })
                    .flatten()
                    .map(|decision| decision.trajectory_json.as_str());
                let trajectory_prefix = super::owner_loop::parse_spec_trajectory_prefix(
                    &campaign.campaign_id,
                    trajectory,
                )?;
                let mut prompt_messages = spec_aggregator_prompt_messages(
                    snapshot,
                    &campaign,
                    &decisions,
                    &rounds,
                    previous_round,
                    &trajectory_prefix,
                )?;
                let evidence = ports
                    .store()
                    .list_consult_evidence(
                        &snapshot.consult.consult_id,
                        Some(panel.evidence_watermark),
                    )
                    .map_err(ManagerOpError::store)?
                    .iter()
                    .map(evidence_record_to_unit)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(ManagerOpError::corrupt)?;
                let drift = evidence_drift_context(&snapshot.consult, &evidence);
                append_evidence_drift_context(&mut prompt_messages.volatile, drift.as_ref());
                // The merge sees no evidence package of its own, so the evidence the
                // targeted gather added for this round rides here with its answers.
                if let Some(record) = ports
                    .store()
                    .get_spec_evidence_regather(&campaign.campaign_id, snapshot.consult.round - 1)
                    .map_err(ManagerOpError::store)?
                {
                    let units = evidence
                        .iter()
                        .filter(|unit| record.unit_ids.contains(&unit.id))
                        .cloned()
                        .collect::<Vec<_>>();
                    let package = render_consult_evidence_package(
                        &snapshot.consult,
                        &units,
                        Path::new(&snapshot.consult.repository_root()),
                    );
                    prompt_messages.volatile.push_str("\n\n");
                    prompt_messages.volatile.push_str(
                        &crate::spec::regather::spec_regather_aggregator_block(&record, &package),
                    );
                }
                if let Some(reads) = merge_reads.as_ref() {
                    prompt_messages.volatile.push_str("\n\n");
                    prompt_messages
                        .volatile
                        .push_str(&spec_merge_reads_instruction(&reads.commit, &reads.tools));
                }
                (
                    spec_aggregator_send_prompt(&prompt_messages),
                    document.sections.keys().cloned().collect::<Vec<_>>(),
                    ConsultPhase::Merge,
                    SPEC_AGGREGATOR_SUBJECT,
                )
            }
            SpecAggregatorLeg::RulingApplication => {
                let plan = self
                    .spec_refire_application_plan(ports.as_ref(), &campaign, &document)
                    .map_err(ManagerOpError::invalid)?;
                let prompt =
                    spec_ruling_application_prompt_for_plan(&document, &plan).ok_or_else(|| {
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
                // The rulings section itself is excluded from the authorization, so
                // the emission ledger refuses any attempt to rewrite the rulings.
                (
                    prompt,
                    spec_ruling_application_sections_for_plan(&document, &plan),
                    ConsultPhase::Fanout,
                    SPEC_RULING_APPLICATION_SUBJECT,
                )
            }
        };
        let fold_bytes = serialized_spec_fold_bytes(&campaign.spec_document_json);
        // The operator's synthesizer pin governs the spec aggregator too - this
        // seat writes the fold and the slice plan, the most expensive and most
        // trusted output of the campaign. Before this call the pin was consumed
        // only by the verdict Synthesize leg, so spec campaigns silently ran
        // their aggregator on panel slot-0 (Fable, then sol) while the operator
        // believed opus-5 was aggregating.
        // The pin is the one frozen when round 0 was seated, and routing must
        // admit it now. A timed refusal of a selected chair asks routing again;
        // an explicit caller pin never switches to a different model.
        let admitted = match seat {
            AggregatorSeat::Member(_) => None,
            AggregatorSeat::Chair(chair) => Some(chair),
            AggregatorSeat::FrozenChair => {
                let round_zero =
                    self.consult_round_zero(ports.as_ref(), &snapshot.consult.consult_id)?;
                self.admit_synthesizer_pin(
                    &snapshot.consult,
                    round_zero.as_ref(),
                    crate::consult::runtime::recovered_chair_pin(snapshot),
                )
                .await?
            }
        };
        let (route_key, mut prompt_params) = synthesizer_pinned_route(
            admitted.as_ref(),
            &aggregator.route_key,
            &aggregator.prompt_params,
        );
        let round_zero = self.consult_round_zero(ports.as_ref(), &snapshot.consult.consult_id)?;
        self.mark_chair_spend_option(
            ports.as_ref(),
            &snapshot.consult,
            round_zero.as_ref(),
            &mut prompt_params,
        )
        .await;
        if known_sections.is_empty() {
            return Err(ManagerOpError::corrupt(
                "spec merge section authorization cannot be empty",
            ));
        }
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
        let attempt = self.prepare_consult_attempt(
            ports.clone(),
            &snapshot.consult,
            phase,
            snapshot.consult.round,
            subject_key,
            attempt_n,
            &route_key,
            prompt_params,
            dynamic_message.as_str().to_string(),
            Some(aggregator_material.fixed_prefix().to_string()),
            spec_merge_tool_surface(
                merge_reads
                    .as_ref()
                    .map(|reads| reads.tools.as_slice())
                    .unwrap_or_default(),
            ),
            aggregator.temperature,
            route_metadata_json(
                Some({
                    let mut context = json!({
                        "spec": true,
                        "round": snapshot.consult.round,
                        (AGGREGATOR_FOLD_BYTES_CONTEXT_KEY): fold_bytes,
                    });
                    if leg == SpecAggregatorLeg::RulingApplication {
                        context["rulingApplication"] = json!(true);
                    }
                    if let Some(admitted) = admitted.as_ref() {
                        admitted.record_chair_reselection(&mut context);
                    }
                    // The session binds to this checkout so the read tools resolve
                    // paths inside the pinned commit; every later operation on the
                    // session reads it back from here.
                    if let Some(reads) = merge_reads.as_ref() {
                        context[SPEC_MERGE_CHECKOUT_CONTEXT_KEY] =
                            json!(reads.checkout.to_string_lossy());
                        context[SPEC_MERGE_COMMIT_CONTEXT_KEY] = json!(reads.commit);
                    }
                    context.to_string()
                }),
                &route_key,
                capacity_from_route_key(&route_key).as_deref(),
                // A seated member's route is not a routing decision of its own;
                // an admitted synthesizer pin is, and its outcome is reported
                // against the decision routing recorded when it admitted the pin.
                admitted
                    .as_ref()
                    .map(|admitted| admitted.decision_id.as_str()),
                admitted
                    .as_ref()
                    .map(|admitted| admitted.decision_surface)
                    .unwrap_or_default(),
                admitted
                    .as_ref()
                    .and_then(|admitted| admitted.prompt_params["project_id"].as_str()),
            ),
        )?;
        // Persist authorization only after the attempt row exists and before its
        // send can be acknowledged, so a replacement runtime needs no rehydration.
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
        Ok(attempt)
    }
}

/// Who runs a spec aggregator leg.
pub(super) enum AggregatorSeat<'a> {
    /// The consult's frozen chair, admitted by routing for this dispatch (or
    /// the panel's first member when no chair was frozen).
    FrozenChair,
    /// A chair routing already admitted for this dispatch: the same model as
    /// the frozen chair, re-selected after the chair's account was refused.
    Chair(crate::consult::runtime::AdmittedSynthesizerPin),
    /// Another panel member, after a provider refused the chair's input.
    Member(&'a PanelMember),
}

/// What a round merge needs to read the repository: the detached checkout its session
/// binds to, the commit that checkout is at, and the AFT read tools it declares.
pub struct SpecMergeReads {
    pub checkout: PathBuf,
    commit: String,
    tools: Vec<Value>,
}

/// Recover only unambiguous references. Member-local ids such as F1 may collide
/// across seats; stamped ids identify one member and take precedence.
pub fn recover_spec_aggregator_details(
    findings: &mut [SpecFinding],
    members: &[SpecFinding],
    stamped_ids: &[String],
) {
    for finding in findings
        .iter_mut()
        .filter(|finding| finding.detail_is_missing())
    {
        let Some(id) = finding.id.as_deref() else {
            continue;
        };
        let stamped = stamped_ids
            .iter()
            .position(|stamped| stamped.eq_ignore_ascii_case(id));
        let candidates = members
            .iter()
            .enumerate()
            .filter(|(_, member)| member.id.as_deref() == Some(id))
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let matched = stamped.or_else(|| (candidates.len() == 1).then(|| candidates[0]));
        if let Some(member) = matched.and_then(|index| members.get(index)) {
            if !member.detail_is_missing() {
                finding.detail = member.detail.clone();
            }
        }
    }
}

pub fn stamped_finding_ids_summary(stamped_ids: &[Option<String>]) -> String {
    let ids = stamped_ids
        .iter()
        .filter_map(Option::as_deref)
        .collect::<Vec<_>>();
    let first_ten = ids.iter().take(10).copied().collect::<Vec<_>>().join(", ");
    let listed = if first_ten.is_empty() {
        "none".to_string()
    } else {
        first_ten
    };
    format!(
        "stamped finding ids carried this round: {listed} ({} total)",
        ids.len()
    )
}

/// The stamped member finding id an aggregator finding restates, if any.
///
/// The aggregator contract lets the aggregator file findings of its own (cited as
/// `own#k` in chair_supply), and those count as round findings. In practice its
/// reply findings also restate the panel findings it has just folded ("Upheld
/// (slot1#2) ... resolved"). Such an entry names a member finding by the id stamped
/// on it in the aggregator's package: it is a disposition of that member finding,
/// not a new finding, and counting it would double the member finding in the round
/// ledger, the trajectory and the novelty rate.
pub fn aggregator_finding_restated_member_id(
    finding: &SpecFinding,
    member_ids: &[String],
) -> Option<String> {
    let id = finding.id.as_deref().map(str::trim).unwrap_or_default();
    if let Some(member_id) = member_ids
        .iter()
        .find(|member| member.eq_ignore_ascii_case(id))
    {
        return Some(member_id.clone());
    }
    // `own#k` is the aggregator's word for a finding of its own. Its text may still
    // name the member findings that led to it.
    if own_finding_label(id).is_some() {
        return None;
    }
    let text = format!("{id} {}", finding.detail).to_ascii_lowercase();
    member_ids
        .iter()
        .find(|id| {
            let id = id.to_ascii_lowercase();
            text.match_indices(&id).any(|(start, _)| {
                let before = text[..start].chars().next_back();
                let after = text[start + id.len()..].chars().next();
                before.is_none_or(|character| !character.is_ascii_alphanumeric())
                    && after.is_none_or(|character| !character.is_ascii_digit())
            })
        })
        .cloned()
}

/// The number in an `own#k` id.
fn own_finding_label(id: &str) -> Option<usize> {
    id.trim().strip_prefix("own#")?.parse().ok()
}

/// Split the aggregator's reply findings into its own findings (kept in the round
/// ledger) and restatements of this round's member findings (left out of it; the
/// raw reply keeps them for audit). The second value maps each original `own#k`
/// position to its new position among the kept findings, or to the member id a
/// dropped restatement cites, so chair_supply citations can be carried over.
pub fn split_aggregator_restatements(
    findings: &[SpecFinding],
    member_ids: &[String],
) -> (Vec<SpecFinding>, Vec<Result<usize, String>>) {
    let mut own = Vec::new();
    let positions = findings
        .iter()
        .map(
            |finding| match aggregator_finding_restated_member_id(finding, member_ids) {
                Some(member_id) => Err(member_id),
                None => {
                    own.push(finding.clone());
                    Ok(own.len() - 1)
                }
            },
        )
        .collect();
    (own, positions)
}

/// Rewrite `own#k` chair_supply citations in a raw convergence assessment after
/// restatements left the aggregator's findings: a kept finding moves to its new
/// position, and a citation of a restatement becomes the member id it restated.
/// `own#k` means the finding that carries this id; without one, the k-th finding.
pub fn remap_own_chair_supply_citations(
    raw: &mut Value,
    findings: &[SpecFinding],
    positions: &[Result<usize, String>],
) {
    let Some(citations) = raw.get_mut("chair_supply").and_then(Value::as_array_mut) else {
        return;
    };
    for citation in citations {
        let Some(label) = citation.as_str().and_then(own_finding_label) else {
            continue;
        };
        let named = findings
            .iter()
            .position(|finding| finding.id.as_deref().and_then(own_finding_label) == Some(label));
        let Some(position) = named
            .or_else(|| label.checked_sub(1))
            .and_then(|index| positions.get(index))
        else {
            continue;
        };
        *citation = match position {
            Ok(index) => Value::String(format!("own#{}", index + 1)),
            Err(member_id) => Value::String(member_id.clone()),
        };
    }
}

/// A member finding that the aggregator restates as blocking and cites in
/// chair_supply blocks from then on: the member may have filed it as a question or
/// a remark, and the fold showed that it needs the owner.
pub fn raise_cited_restatements(
    raw: Option<&Value>,
    findings: &[SpecFinding],
    positions: &[Result<usize, String>],
    member_findings: &mut [SpecFinding],
    member_ids: &[String],
) {
    let cited = raw
        .and_then(|raw| raw.get("chair_supply"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .collect::<Vec<_>>();
    for (finding, position) in findings.iter().zip(positions) {
        let Err(member_id) = position else {
            continue;
        };
        if !finding.blocking || !cited.contains(&member_id.as_str()) {
            continue;
        }
        if let Some(index) = member_ids.iter().position(|id| id == member_id) {
            member_findings[index].blocking = true;
        }
    }
}

/// Attempt error code for a merge whose only defect was its chair_supply ids. The
/// successor attempt asks for the corrected id list alone and reuses the rejected
/// reply and its emitted sections (see `spec_merge_chair_supply_correction`).
pub const SPEC_CHAIR_SUPPLY_REASK_CODE: &str = prefrontal_core::campaign::spec::CHAIR_SUPPLY_REASK;
/// Attempt error code for a chair_supply correction whose answer was not an id list.
pub const SPEC_CHAIR_SUPPLY_CORRECTION_INVALID_CODE: &str =
    "aggregator_chair_supply_correction_invalid";

/// Key in a merge attempt's registry context recording that its one reply
/// continuation was claimed (see `continue_malformed_spec_merge_reply`).
pub const SPEC_MERGE_REPLY_CONTINUATION_KEY: &str = "mergeReplyContinuation";
/// First line of the continuation message. The harvest finds the message in the
/// session transcript by it, to tell a continuation still awaiting its answer from
/// one that was answered.
pub const SPEC_MERGE_REPLY_CONTINUATION_HEADER: &str = "FINAL REPLY WAS NOT ONE JSON OBJECT";
// A repair already sent by older versions remains in the transcript; follow it by its saved header.
const SPEC_MERGE_DEADLINE_CONTINUATION_HEADER: &str = "MERGE TIME IS UP";
const SPEC_MERGE_CONTINUATION_CAUSE_DEADLINE: &str = "deadline";

/// Check for a legacy continuation that asks only for the final reply, not more sections.
/// time. Such a merge only owes its final reply; no more sections are recorded.
pub fn spec_merge_deadline_continuation_claimed(attempt: &LlmAttemptRecord) -> bool {
    spec_merge_reply_continuation_claimed(attempt)
        && attempt
            .registry_context_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .is_some_and(|context| {
                context[SPEC_MERGE_REPLY_CONTINUATION_KEY]["cause"]
                    == SPEC_MERGE_CONTINUATION_CAUSE_DEADLINE
            })
}

/// Whether this attempt already claimed its reply continuation. The claim names the
/// attempt it belongs to, because a successor inherits its predecessor's context.
pub fn spec_merge_reply_continuation_claimed(attempt: &LlmAttemptRecord) -> bool {
    attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|context| {
            context
                .get(SPEC_MERGE_REPLY_CONTINUATION_KEY)
                .and_then(|marker| marker.get("attemptId"))
                .and_then(Value::as_str)
                .map(|id| id == attempt.attempt_id)
        })
        .unwrap_or(false)
}

/// Check whether a reply-only repair prompt has no subsequent assistant turn.
pub fn spec_merge_reply_continuation_pending(messages: &[CanonicalMessage]) -> bool {
    let Some(asked) = messages.iter().rposition(|message| {
        message.role == "user"
            && message.parts.iter().any(|part| {
                matches!(part, CanonicalPart::Text { text }
                    if text.starts_with(SPEC_MERGE_REPLY_CONTINUATION_HEADER)
                        || text.starts_with(SPEC_MERGE_DEADLINE_CONTINUATION_HEADER))
            })
    }) else {
        return false;
    };
    !messages[asked + 1..]
        .iter()
        .any(|message| message.role == "assistant")
}

/// How a continuation asks for the final metadata object. A merge whose send carries
/// the aggregator's reply contract answers through one submit_result call (the only
/// tool it may still call); a merge sent without one replies with the JSON alone.
pub fn spec_merge_final_reply_request(structured: bool) -> &'static str {
    if structured {
        "Call no tool other than submit_result, including emit_section. Finish with exactly one submit_result call whose input is the final metadata JSON object described in the system instructions; if no submit_result tool is offered, reply with only that JSON object: no prose, no code fence, no second object, and no other text before or after it."
    } else {
        "Do not call any tools, including emit_section. Reply with only the final metadata JSON object described in the system instructions: no prose, no code fence, no second object, and no other text before or after it."
    }
}

/// The continuation's user message: what was wrong with the last reply, and a
/// request for the final JSON object alone. `invalid_submission` says the reply was
/// a submit_result input that failed the reply schema, and `parse_error` then holds
/// Broca's validation errors rather than a JSON parse error.
pub fn spec_merge_reply_continuation_prompt(
    parse_error: &str,
    structured: bool,
    invalid_submission: bool,
) -> String {
    if invalid_submission {
        return format!(
            "{SPEC_MERGE_REPLY_CONTINUATION_HEADER}\nYour merge is kept: every section you emitted with emit_section stands. Your last submit_result input was refused because it does not match the reply schema ({parse_error}). Its input is the final metadata JSON object itself, with the members the schema names at its top level (not wrapped in another object), and every listed error corrected.\n{}",
            spec_merge_final_reply_request(structured)
        );
    }
    format!(
        "{SPEC_MERGE_REPLY_CONTINUATION_HEADER}\nYour merge is kept: every section you emitted with emit_section stands. Your last reply was refused because it is not exactly one JSON object ({parse_error}).\n{}",
        spec_merge_final_reply_request(structured)
    )
}

/// The continuation send: the merge's model, sampling settings, cache controls
/// and reply schema, with the continuation prompt. `tools`
/// and `system` are left out, so Broca keeps the session's frozen tool surface and the
/// cached prompt prefix from the merge's first send. The `structured_output` member is
/// kept byte for byte: it applies per run, and every send of the session carries the
/// same schema. The send path still drops it unless Broca's role.describe lists the structured_output
/// capability group. `auth` is kept too: a merge on an API-key route was sent with
/// the key's credential pin, Broca does not carry a per-send pin over to the
/// session's later runs, and without it the continuation would run on the
/// provider's default subscription logins.
pub fn spec_merge_reply_continuation_payload(frozen: &Value, prompt: String) -> Value {
    let mut payload = json!({ "prompt": prompt });
    for key in [
        "model",
        "auth",
        "generation",
        "cache",
        "work_class",
        "conversation_key",
        prefrontal_base::structured_output::SEND_FIELD,
    ] {
        if let Some(value) = frozen.get(key).filter(|value| !value.is_null()) {
            payload[key] = value.clone();
        }
    }
    prefrontal_base::llm_runner_consumer::send_policy::remove_model_limits(&mut payload);
    prefrontal_base::llm_runner_consumer::apply_keep_warm_for_purpose(&mut payload, "spec.merge");
    payload
}

#[cfg(any(test, feature = "test-support"))]
pub fn spec_dispatch_check_after_current_read_for_test() {
    // Take the callback before invoking it: the competing pass enters this
    // same function and must not run the callback a second time.
    let interleave = SPEC_DISPATCH_CHECK_AFTER_CURRENT_READ.with(|hook| hook.borrow_mut().take());
    if let Some(interleave) = interleave {
        interleave();
    }
}

/// Scripted tests have no Broca: record the wire request instead of sending it.
pub fn record_spec_merge_reply_continuation_for_test(
    session: &str,
    send_id: &str,
    payload: Value,
) -> Result<(), String> {
    #[cfg(any(test, feature = "test-support"))]
    if prefrontal_base::test_mode::active() {
        let request =
            prefrontal_base::llm_runner_consumer::inherited_send_request(session, send_id, payload)
                .map_err(|error| error.to_string())?;
        SPEC_MERGE_REPLY_CONTINUATION_SENDS
            .with(|sends| sends.borrow_mut().push((session.to_string(), request)));
        return Ok(());
    }
    #[cfg(not(any(test, feature = "test-support")))]
    let _ = (session, send_id, payload);
    Err("scripted consult probes cannot send a reply continuation".to_string())
}

#[cfg(any(test, feature = "test-support"))]
pub fn take_spec_merge_reply_continuation_sends_for_test() -> Vec<(String, Value)> {
    SPEC_MERGE_REPLY_CONTINUATION_SENDS.with(|sends| std::mem::take(&mut *sends.borrow_mut()))
}

/// The chair_supply citations that name no blocking finding of this round.
pub fn invalid_chair_supply_citations(
    raw: Option<&Value>,
    findings: &[SpecFinding],
    stamped_ids: &[Option<String>],
) -> Vec<String> {
    let cited = raw
        .and_then(|raw| raw.get("chair_supply"))
        .and_then(Value::as_array)
        .map(|cited| {
            cited
                .iter()
                .map(|citation| {
                    citation
                        .as_str()
                        .map_or_else(|| citation.to_string(), str::to_string)
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let canonical = canonical_chair_supply_ids(findings, stamped_ids, &cited);
    cited
        .into_iter()
        .zip(canonical)
        .filter(|(_, id)| {
            !findings
                .iter()
                .enumerate()
                .any(|(index, finding)| finding.blocking && owner_loop_finding_id(index) == *id)
        })
        .map(|(citation, _)| citation)
        .collect()
}

/// Decide whether an invalid convergence assessment is wrong ONLY in its
/// chair_supply ids, and if so build the narrow re-ask prompt that asks for the
/// corrected id list alone.
///
/// The test is conservative: the assessment must validate once the invalid
/// citations are dropped. Anything else wrong with it keeps the full re-ask.
/// `own_positions` maps each own finding's position in the reply as returned to its
/// position among the kept findings, so the prompt names own findings the way the
/// rejected reply numbered them (the correction is merged back into that reply).
pub fn spec_chair_supply_only_correction(
    raw: Option<&Value>,
    trajectory_prefix: &[u32],
    findings: &[SpecFinding],
    stamped_ids: &[Option<String>],
    own_positions: &[Result<usize, String>],
    known_sections: &[String],
    reason: &str,
) -> Option<String> {
    let raw = raw?;
    let invalid = invalid_chair_supply_citations(Some(raw), findings, stamped_ids);
    if invalid.is_empty() {
        return None;
    }
    let mut stripped = raw.clone();
    if let Some(cited) = stripped
        .get_mut("chair_supply")
        .and_then(Value::as_array_mut)
    {
        cited.retain(|citation| {
            let text = citation
                .as_str()
                .map_or_else(|| citation.to_string(), str::to_string);
            !invalid.contains(&text)
        });
    }
    parse_owner_loop_assessment(
        Some(&stripped),
        trajectory_prefix,
        findings,
        stamped_ids,
        known_sections,
    )
    .ok()?;
    // Kept own findings, by the `own#k` id that the rejected reply gave them, or by
    // their position in it.
    let own_ids = findings
        .iter()
        .zip(stamped_ids)
        .filter(|(_, stamped)| stamped.is_none())
        .map(|(finding, _)| finding.id.as_deref().and_then(own_finding_label))
        .collect::<Vec<_>>();
    let own_label = |kept: usize| {
        own_ids
            .get(kept)
            .copied()
            .flatten()
            .or_else(|| {
                own_positions
                    .iter()
                    .position(|position| *position == Ok(kept))
                    .map(|original| original + 1)
            })
            .map(|label| format!("own#{label}"))
    };
    let mut own_seen = 0usize;
    let citable = findings
        .iter()
        .zip(stamped_ids)
        .filter_map(|(finding, stamped)| {
            let id = match stamped {
                Some(id) => Some(id.clone()),
                None => {
                    own_seen += 1;
                    own_label(own_seen - 1)
                }
            }?;
            finding.blocking.then(|| {
                format!(
                    "- {id} | {} | {}",
                    spec_member_table_cell(finding.section.as_deref().unwrap_or("none")),
                    spec_member_table_cell(spec_member_first_sentence(&finding.detail))
                )
            })
        })
        .collect::<Vec<_>>();
    let invalid = invalid
        .iter()
        .map(|citation| {
            citation
                .strip_prefix("own#")
                .and_then(|position| position.parse::<usize>().ok())
                .and_then(|position| position.checked_sub(1))
                .and_then(own_label)
                .unwrap_or_else(|| citation.clone())
        })
        .collect::<Vec<_>>();
    Some(format!(
        "CHAIR SUPPLY ID CORRECTION\nYour merge is kept: every section you emitted and every other field of your reply stand as returned. Only convergence_assessment.chair_supply is refused, because these citations name no blocking finding of this round: {}.\nValidation said: {reason}\n\nchair_supply cites only blocking findings that need literal owner content or facts, by the ids listed below exactly as written: package-stamped member ids (`slotN#k`) or `own#k` for a finding of your own reply. Do not call emit_section. Return exactly one JSON object with chair_supply: [\"<id>\", ...] (an empty list when no blocking finding needs owner content), [] for every other list, and null for schema, summary, convergence_assessment and slice_plan.\n\nBLOCKING FINDINGS OF THIS ROUND (id | section | first sentence)\n{}",
        invalid.join(", "),
        if citable.is_empty() { "none".to_string() } else { citable.join("\n") },
    ))
}

/// Merge a chair_supply id correction into the rejected reply it answers. The
/// correction may be `{"chair_supply": [...]}` or a reply carrying
/// `convergence_assessment.chair_supply`; everything else comes from the rejected
/// reply unchanged.
pub fn spec_merge_chair_supply_correction(
    predecessor: &LlmAttemptRecord,
    correction: &str,
) -> Result<String, String> {
    let rejected = predecessor.rejected_text.as_deref().ok_or_else(|| {
        "the rejected merge reply this correction answers was not retained".to_string()
    })?;
    let mut reply: Value = decode_spec_merge_reply_json(rejected)
        .map_err(|error| format!("the retained merge reply is not JSON: {error}"))?;
    let correction: Value = decode_spec_merge_reply_json(correction)
        .map_err(|error| format!("chair_supply correction is not one JSON object: {error}"))?;
    let ids = correction
        .get("chair_supply")
        .filter(|ids| !ids.is_null())
        .or_else(|| correction.pointer("/convergence_assessment/chair_supply"))
        .or_else(|| correction.get("chair_supply"))
        .filter(|ids| {
            ids.is_null()
                || ids
                    .as_array()
                    .is_some_and(|ids| ids.iter().all(Value::is_string))
        })
        .map(|ids| {
            if ids.is_null() {
                serde_json::json!([])
            } else {
                ids.clone()
            }
        })
        .ok_or_else(|| {
            "chair_supply correction must be {\"chair_supply\": [\"<id>\", ...]}".to_string()
        })?;
    let assessment = reply
        .get_mut("convergence_assessment")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| "the retained merge reply has no convergence_assessment".to_string())?;
    assessment.insert("chair_supply".to_string(), ids);
    Ok(reply.to_string())
}

/// Translate the aggregator's chair_supply citations into the ledger's positional
/// ids. Package-stamped member ids and `own#k` references resolve first. Older
/// model-authored labels remain fallbacks so already-running rounds can finish.
/// A citation that matches nothing stays verbatim so validation names it in the
/// reask.
pub fn canonical_chair_supply_ids(
    findings: &[SpecFinding],
    stamped_ids: &[Option<String>],
    cited: &[String],
) -> Vec<String> {
    let positional: Vec<String> = (0..findings.len()).map(owner_loop_finding_id).collect();
    cited
        .iter()
        .map(|citation| {
            let trimmed = citation.trim();
            if let Some(index) = stamped_ids
                .iter()
                .position(|id| id.as_deref() == Some(trimmed))
            {
                return owner_loop_finding_id(index);
            }
            if let Some(index) = trimmed
                .strip_prefix("own#")
                .and_then(|position| position.parse::<usize>().ok())
                .filter(|position| *position >= 1)
                .map(|position| position - 1)
                .filter(|index| stamped_ids.get(*index).is_some_and(Option::is_none))
            {
                return owner_loop_finding_id(index);
            }
            if positional.iter().any(|id| id == trimmed) {
                return trimmed.to_string();
            }
            let lowered = trimmed.to_ascii_lowercase();
            if let Some(index) = findings.iter().position(|finding| {
                finding
                    .id
                    .as_deref()
                    .is_some_and(|own| own.trim().eq_ignore_ascii_case(trimmed))
            }) {
                return owner_loop_finding_id(index);
            }
            // The finding shape offers no id field the model can see, so models
            // label findings inside the text instead (`[F-ARCH-LAYOUT] ...`) and
            // cite that label; and some cite `<section>:<slug of the detail>`.
            // Both are the model's own names for its own findings, so they
            // resolve like an explicit id; only a name matching nothing reasks.
            if let Some(index) = findings.iter().position(|finding| {
                bracketed_label(&finding.detail)
                    .is_some_and(|label| label.eq_ignore_ascii_case(trimmed))
            }) {
                return owner_loop_finding_id(index);
            }
            if let Some((section, slug)) = lowered.split_once(':') {
                // The cited slug is slugified too: a model keeps `ts_ms` from an
                // identifier where this slugger writes `ts-ms`, and the two must
                // meet on the same bytes after slug normalization.
                let slug = slugify(slug);
                if let Some(index) = findings.iter().position(|finding| {
                    finding
                        .section
                        .as_deref()
                        .is_some_and(|own| own.eq_ignore_ascii_case(section))
                        && slugify(&finding.detail).starts_with(&slug)
                }) {
                    return owner_loop_finding_id(index);
                }
            }
            // `r2#11`: the round the package labeled plus the finding's position in
            // it. The round is the current one by construction, so the position
            // alone resolves.
            let round_positional = lowered
                .strip_prefix('r')
                .and_then(|rest| rest.split_once('#'))
                .filter(|(round, _)| {
                    !round.is_empty() && round.chars().all(|ch| ch.is_ascii_digit())
                })
                .map(|(_, position)| position);
            let digits = round_positional
                .unwrap_or(&lowered)
                .trim_start_matches("finding-")
                .trim_start_matches("finding")
                .trim_start_matches('f')
                .trim_start_matches('#')
                .trim_start_matches('-');
            if let Ok(number) = digits.parse::<usize>() {
                if number >= 1 && number <= findings.len() {
                    return owner_loop_finding_id(number - 1);
                }
            }
            trimmed.to_string()
        })
        .collect()
}

/// A finding label the model wrote at the head of its own text, `[F-ARCH-LAYOUT] ...`.
pub fn bracketed_label(detail: &str) -> Option<&str> {
    let rest = detail.trim_start().strip_prefix('[')?;
    let (label, _) = rest.split_once(']')?;
    let label = label.trim();
    (!label.is_empty() && !label.contains(char::is_whitespace)).then_some(label)
}

/// Lowercase words joined by single hyphens, the way a model slugs a finding it
/// cites as `<section>:<slug>`.
pub fn slugify(text: &str) -> String {
    let mut slug = String::with_capacity(text.len());
    let mut pending_hyphen = false;
    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() {
            if pending_hyphen && !slug.is_empty() {
                slug.push('-');
            }
            pending_hyphen = false;
            slug.push(ch.to_ascii_lowercase());
        } else {
            pending_hyphen = true;
        }
    }
    slug
}

pub fn spec_aggregator_reply_field_list(fence_units: usize) -> String {
    format!(
        "{SPEC_AGGREGATOR_REPLY_FIELD_LIST_BEGIN}\n\
- schema: \"{SPEC_AGGREGATOR_REPLY_SCHEMA_V1}\"\n\
- findings: array\n\
- findings[].category: substance_theater | doneness | scope_honesty | coherence | downstream_usability\n\
- findings[].detail: prose (use an explicit absence statement when no detail is available)\n\
- findings[].blocking: boolean\n\
- findings[].section: section name or null\n\
 - revised_sections: array of exact section names whose complete bodies are emitted through emit_section\n\
  - unrevised_sections: array of {{section, reason}} entries for selected sections carried forward unchanged, or []\n\
  - ruling_dispositions: array of {{ruling, disposition}} entries for each OWNER GUIDANCE ruling id; disposition is \"applied: ...\", \"not applied: <reason>\", or {{\"status\":\"superseded\",\"by\":\"<ruling id>\"}}; [] when no owner guidance is listed\n\
- slice_plan: null or object\n\
- slice_plan.schema: 1\n\
- slice_plan.declared_slice_count: integer\n\
- slice_plan.shared_serialized_paths: array of source paths shared only by serialized integration-ref slices (empty when none)\n\
- slice_plan.slices: array\n\
- slice_plan.slices[].id: string\n\
- slice_plan.slices[].acceptance_criteria: array of strings\n\
- slice_plan.slices[].dependencies: array of earlier slice IDs\n\
- slice_plan.slices[].file_fence: non-empty array of paths naming files, or at most one crate's or package's subtree (never a whole top-level tree such as crates/**, packages/**, tests/**, docs/** or **); a slice whose only output is a report or inventory fences that report file\n\
 - slice size: a slice spans at most {fence_units} crates, packages or top-level trees and carries at most 12 acceptance-criteria lines; larger work is split into more slices\n\
 - a slice carries at most 12 acceptance-criteria lines; larger work is split into more slices\n\
- convergence_assessment: object or null when owner-loop mode is off\n\
- chair_supply: [] except for a chair-supply id correction, which uses a list of ids, [] for every other list, and null scalar metadata\n\
- summary: concise prose\n\
Include every reply member; use [] for inapplicable lists, never null or the string \"null\".\n\
{SPEC_AGGREGATOR_REPLY_FIELD_LIST_END}"
    )
}

#[cfg(any(test, feature = "test-support"))]
pub fn spec_aggregator_reply_field_list_section(prompt: &str) -> Option<&str> {
    prompt
        .split_once(SPEC_AGGREGATOR_REPLY_FIELD_LIST_BEGIN)
        .and_then(|(_, tail)| tail.split_once(SPEC_AGGREGATOR_REPLY_FIELD_LIST_END))
        .map(|(fields, _)| fields)
}

/// Which emit_section aggregator leg is being prepared: the merge that closes a
/// review round, or the one-off pass that applies a refire's chair rulings to the
/// assembled draft before round 0's panel reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpecAggregatorLeg {
    RoundMerge,
    RulingApplication,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecAggregatorPromptMessages {
    pub invariant: String,
    pub volatile: String,
}

/// Broca currently accepts one prompt string. Keep the compatibility join at
/// the send boundary so prompt_blocks can replace this function without changing
/// either renderer block.
pub fn spec_aggregator_send_prompt(messages: &SpecAggregatorPromptMessages) -> String {
    format!(
        "{}\n\n{SPEC_AGGREGATOR_VOLATILE_BOUNDARY}\n\n{}",
        messages.invariant, messages.volatile
    )
}

/// Return section names that have ever acquired a replacement body in a stored
/// round. The append-only round ledger makes this set monotonic without comparing
/// current prose with a reconstructed historical document.
pub fn spec_sections_changed_since_round_one(
    rounds: &[SpecRoundRecord],
) -> Result<BTreeSet<String>, ManagerOpError> {
    let mut changed = BTreeSet::new();
    for round in rounds {
        let accepted =
            serde_json::from_str::<BTreeMap<String, String>>(&round.accepted_sections_json)
                .map_err(|error| {
                    ManagerOpError::corrupt(format!(
                        "spec round {} accepted sections: {error}",
                        round.round
                    ))
                })?;
        changed.extend(accepted.into_keys());
    }
    Ok(changed)
}

pub fn render_spec_fold_sections(
    heading: &str,
    sections: &BTreeMap<String, String>,
    include: impl Fn(&str) -> bool,
) -> String {
    let body = sections
        .iter()
        .filter(|(section, _)| include(section))
        .map(|(section, body)| {
            let budget = spec_merge_section_byte_budget(sections, section)
                .map(|budget| format!("\nSection byte budget this round: {budget}"))
                .unwrap_or_default();
            format!(
                "## {section}\nSection bytes: {}{budget}\n\n{}",
                body.len(),
                demote_spec_fold_body_headings(body.trim_end())
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    if body.is_empty() {
        format!("{heading}\nNone.")
    } else {
        format!("{heading}\n{body}")
    }
}

pub fn spec_aggregator_prompt_messages(
    snapshot: &ConsultSnapshot,
    campaign: &CampaignRecord,
    decisions: &[SpecDecisionRecord],
    rounds: &[SpecRoundRecord],
    previous_round: Option<&SpecRoundRecord>,
    trajectory_prefix: &[u32],
) -> Result<SpecAggregatorPromptMessages, ManagerOpError> {
    let document = stored_spec_document(campaign)?;
    let member_replies = snapshot
        .member_verdicts
        .iter()
        .filter(|verdict| verdict.round == snapshot.consult.round)
        .filter_map(|verdict| {
            serde_json::from_str::<Value>(&verdict.verdict_json)
                .ok()
                .map(|mut reply| {
                    if let Some(findings) = reply.get_mut("findings").and_then(Value::as_array_mut)
                    {
                        for (index, finding) in findings.iter_mut().enumerate() {
                            if let Some(finding) = finding.as_object_mut() {
                                finding.insert(
                                    "id".to_string(),
                                    Value::String(spec_member_finding_id(
                                        &verdict.member_key,
                                        index,
                                    )),
                                );
                            }
                        }
                    }
                    let mut entry = json!({"member": verdict.member_key, "reply": reply});
                    if partial::is_partial(verdict) {
                        entry["partial"] = json!(true);
                    }
                    entry
                })
        })
        .collect::<Vec<_>>();
    let vocabulary = SPEC_FINDING_CATEGORIES
        .iter()
        .map(|category| format!("- {}: {}", category.token(), category.definition()))
        .collect::<Vec<_>>()
        .join("\n");
    let spine = format!(
        "required sections: {}; recommended (non-blocking) sections: {}",
        SPEC_DRAFT_REQUIRED_SECTIONS.join(", "),
        SPEC_DRAFT_RECOMMENDED_SECTIONS.join(", "),
    );
    // A spec round is never forced final at the round cap: the round's
    // convergence assessment decides when the campaign folds and mints.
    let final_instruction =
        "Select only revisions supported by the replies and leave unrelated sections unchanged.";
    let shrink_recovery = spec_shrink_recovery_prompt(previous_round);
    let fence_units = document.plan_caps().max_fence_units;
    let slice_plan_recovery = spec_slice_plan_rejection_recovery_prompt(
        previous_round,
        campaign.integration_ref.as_deref(),
        fence_units,
    );
    let previous_plan = super::plan_carry::previous_slice_plan_prompt(previous_round);
    let known_sections = document
        .sections
        .keys()
        .map(|name| name.trim().to_ascii_lowercase())
        .collect::<Vec<_>>();
    let rulings = campaign_normative_rulings(campaign, decisions)?;
    let ruling_tickets =
        spec_unapplied_ruling_ticketed_sections(&rulings, &document.sections, rounds);
    let rulings_block = format!(
        "{}{}",
        spec_normative_rulings_prompt_block(&rulings, &document.sections, &ruling_tickets),
        spec_owner_guidance_prompt_block(&pending_owner_guidance_rulings(
            &rulings,
            snapshot.consult.round
        )),
    );
    let mut indicted = spec_indicted_sections(&member_replies, &known_sections);
    indicted.extend(ruling_tickets);
    let indicted = indicted.into_iter().collect::<BTreeSet<_>>();
    let indictment = if indicted.is_empty() {
        String::new()
    } else {
        format!(
            "\n\nSECTIONS UNDER INDICTMENT THIS ROUND\n{}\nEach one carries at least one blocking finding or is affected by a normative ruling. For every listed section, either name it in revised_sections and emit its complete replacement body through emit_section, or name it in unrevised_sections as {{\"section\": \"<section name>\", \"reason\": \"why revising it is wrong or premature\"}}. A refusal with a reason is preferred over a cosmetic edit. Omitting an indicted section from both dispositions is a contract violation that leaves it visibly indicted-unrevised.",
            indicted
                .iter()
                .map(|section| format!("- {section}"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    };
    let changed = spec_sections_changed_since_round_one(rounds)?;
    let unchanged_sections = render_spec_fold_sections(
        "CURRENT SPEC DOCUMENT\nFOLD SECTIONS UNCHANGED SINCE ROUND 1",
        &document.sections,
        |section| !changed.contains(section),
    );
    let changed_sections = render_spec_fold_sections(
        "CURRENT SPEC DOCUMENT CONTINUED\nFOLD SECTIONS CHANGED SINCE ROUND 1",
        &document.sections,
        |section| changed.contains(section),
    );
    let reply_fields = spec_aggregator_reply_field_list(fence_units);
    let owner_loop_contract =
        "OWNER LOOP CONTRACT\nThe round-varying message supplies the exact assessment trajectory. Return convergence_assessment with trajectory copied verbatim, novelty_rate from 0 to 1, chair_supply containing only blocking findings that need literal owner content or facts, verdict CONTINUE, FOLD_AND_MINT, or ESCALATE, continue_rounds of at least 1 for CONTINUE (null otherwise), and a one-paragraph read. chair_supply cites finding ids exactly as stamped in the package (`slotN#k`), or `own#k` for a finding you introduce in this reply; never a slug, label, or number of your own. The module appends this round's deduplicated count and validates the copied prefix. Always return a candidate slice_plan so an owner can fold and mint without another model round.";
    let execution_and_composition = spec_slice_plan_execution_and_composition_prompt(
        campaign.integration_ref.as_deref(),
        fence_units,
        &document.read_only,
    );
    let fold_bytes = document.sections.values().map(String::len).sum::<usize>();
    let new_section_budget = spec_merge_new_section_byte_budget(&document.sections);
    let invariant = format!(
        "SPEC AGGREGATOR SKELETON LEG\nCAMPAIGN {}\nSPEC AGGREGATOR REPLY SCHEMA {SPEC_AGGREGATOR_REPLY_SCHEMA_V1}\nFOLD BYTE BUDGET\nCurrent section-body bytes: {fold_bytes}\nFold ceiling: {SPEC_DRAFT_MAX_BYTES}\nEach rendered section carries its current byte size and its byte budget this round. emit_section refuses a body larger than its section's budget and records nothing; consolidate that section (merge duplicated constraints, cut restatements) and emit it again within budget. Bytes that you cut from one section in this merge are added to the budget of the sections that you emit after it, so when the fold is nearly full, shorten and emit a long section first, then the one that has to grow. A section not yet in the fold has a budget of {new_section_budget} bytes.\n{reply_fields}\n\nEMIT_SECTION CONTRACT\nReturn exactly one JSON object after calling emit_section once for every selected section's complete replacement body. revised_sections contains the exact emitted section names. A selected section left unchanged requires a non-empty reason in unrevised_sections. SECTION BODIES ARE FORBIDDEN IN THE FINAL JSON REPLY.\n\nFINDING CONTRACT\nEvery finding is {{category, detail, blocking, section}} and uses one category below; every finding MUST include the detail key. Use a short explicit absence statement when no further prose is available.\n{vocabulary}\n\nWILDCARD TEXT CONTRACT: Wildcards in configuration examples must be described on the same line as a tsconfig or biome setting, or explicitly labelled a config value or config literal. Quoting alone does not identify configuration. File citations must name concrete files; slice file_fence entries are repository-relative. A file_fence glob must match files that exist already, except new-folder/** for a folder that the slice creates (not new-folder/*); name a new file by its full path.\n\nSLICE PLAN CONTRACT\nslice_plan is null while blocking findings remain. When blockers are resolved, or on a forced-final pass, return {{schema:1,declared_slice_count:N,shared_serialized_paths:[optional shared source paths],slices:[{{id,acceptance_criteria,dependencies,file_fence}}]}}. declared_slice_count equals the number of entries. Each dependency names an earlier slice in this plan. Each file_fence is an array of glob strings.\n{execution_and_composition}\n\nSECTION SPINE\n{spine}\nAdapt-in section names may be selected by domain. revised_sections is a name list, not a section-body object.\n\n{owner_loop_contract}\n\n{unchanged_sections}",
        campaign.campaign_id,
    );
    let trajectory = serde_json::to_string(trajectory_prefix).unwrap_or_else(|_| "[]".to_string());
    let volatile = format!(
        "ASSESSMENT TRAJECTORY\n{trajectory}\nCopy this trajectory exactly when the owner-loop contract requires convergence_assessment.\n\n{changed_sections}{rulings_block}\n\nMEMBER REPLIES\n{}\n\nFINAL INSTRUCTION\n{final_instruction}{indictment}{shrink_recovery}{slice_plan_recovery}{previous_plan}\n\nROUND\n{}",
        serde_json::to_string_pretty(&member_replies)
            .unwrap_or_else(|_| Value::Array(member_replies).to_string()),
        snapshot.consult.round,
    );
    Ok(SpecAggregatorPromptMessages {
        invariant: caller_context_prompt(campaign.panel_context.as_deref(), invariant),
        volatile,
    })
}

/// Test helper: the aggregator prompt as the single string the send path builds,
/// composed from the same two production steps.
#[cfg(any(test, feature = "test-support"))]
pub fn spec_aggregator_prompt(
    snapshot: &ConsultSnapshot,
    campaign: &CampaignRecord,
    decisions: &[SpecDecisionRecord],
    rounds: &[SpecRoundRecord],
    previous_round: Option<&SpecRoundRecord>,
    trajectory_prefix: &[u32],
) -> Result<String, ManagerOpError> {
    let messages = spec_aggregator_prompt_messages(
        snapshot,
        campaign,
        decisions,
        rounds,
        previous_round,
        trajectory_prefix,
    )?;
    Ok(spec_aggregator_send_prompt(&messages))
}

pub const AGGREGATOR_FOLD_BYTES_CONTEXT_KEY: &str = "aggregatorFoldBytes";
pub const SPEC_SLICE_PLAN_REASK_SUBJECT: &str = "spec-aggregator-slice-plan";
pub const SPEC_MINT_ONLY_AGGREGATOR_SUBJECT: &str = "spec-mint-only-aggregator";

pub const CANCELING_ORPHAN_GRACE_MS: i64 = 5 * 60 * 1_000;
pub const EMPTY_AVAILABLE_MODELS_REASON: &str = "availableModels must be a non-empty catalog union";
/// Error code returned to the aggregator, as the emit_section tool result, when
/// a body is larger than its section's byte budget for the round.
pub const SPEC_SECTION_OVER_BUDGET_CODE: &str = "section_over_budget";
/// Error code returned to the aggregator, as the emit_section tool result, once a
/// section has been refused over its budget as often as one merge attempt allows.
pub const SPEC_SECTION_BUDGET_EXHAUSTED_CODE: &str = "section_budget_exhausted";
/// The over-budget refusal that closes a section for the rest of a merge attempt.
/// The two refusals before it name the cut still needed.
pub const SPEC_SECTION_BUDGET_REFUSAL_LIMIT: u32 = 3;

/// How many times `attempt` has refused section `key` over its budget, from the
/// counts kept in the attempt's registry context. Counts written for another
/// attempt (a successor copies its predecessor's context) do not apply.
pub fn spec_merge_section_refusals(attempt: &LlmAttemptRecord, key: &str) -> u32 {
    attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|context| {
            let refusals = context.get(prefrontal_core_store::SPEC_SECTION_BUDGET_REFUSALS_KEY)?;
            if refusals.get("attemptId").and_then(Value::as_str)
                != Some(attempt.attempt_id.as_str())
            {
                return None;
            }
            refusals.get("sections")?.get(key)?.as_u64()
        })
        .map_or(0, |count| u32::try_from(count).unwrap_or(u32::MAX))
}

/// The emit_section refusal for a body over its section's budget. `refusal` is
/// this refusal's number for the section in the merge attempt; the second one
/// says the next call is the last.
pub fn spec_section_over_budget(
    section_name: &str,
    current: usize,
    body_len: usize,
    budget: usize,
    refusal: u32,
) -> ManagerOpError {
    let cut = body_len.saturating_sub(budget);
    // Rounded up, so a cut of a few bytes never reads as 0%.
    let percent = (cut.saturating_mul(100)).div_ceil(body_len.max(1));
    let last = if refusal + 1 >= SPEC_SECTION_BUDGET_REFUSAL_LIMIT {
        format!(" This is the last attempt for '{section_name}' in this merge: if the next body is still over {budget} bytes, the section keeps its current text for this round and emit_section refuses it from then on.")
    } else {
        String::new()
    };
    ManagerOpError {
        code: SPEC_SECTION_OVER_BUDGET_CODE,
        message: format!(
            "emit_section refused for section '{section_name}': it is {current} bytes now, this body is {body_len} bytes, and its budget this round is {budget} bytes. Nothing was recorded. Cut at least {cut} bytes ({percent}% of this body). Consolidate instead of appending: merge duplicated constraints, cut restatements of other sections and of the findings, and replace superseded text rather than adding to it. If this section really needs the room, emit a shortened body of another long section first; what you cut there is added here. Then call emit_section again for '{section_name}' with a complete body of at most {budget} bytes. Leaving the section unchanged is allowed when its change is small: do not emit it, and name it in unrevised_sections with the change you intended as the reason.{last}"
        ),
    }
}

/// The emit_section refusal once a section has used up its over-budget refusals
/// in this merge attempt.
pub fn spec_section_budget_exhausted(section_name: &str) -> ManagerOpError {
    ManagerOpError {
        code: SPEC_SECTION_BUDGET_EXHAUSTED_CODE,
        message: format!(
            "emit_section refused for section '{section_name}': its over-budget refusals for this merge are used up, so nothing more is recorded for it. The section keeps its current text for this round (a body already recorded for it in this merge still stands). Do not call emit_section for '{section_name}' again. Unless a body for it was already recorded in this merge, leave it out of revised_sections and record the change you intended in the reply's unrevised_sections, with '{section_name}' as the key and the intended change as the reason. Then finish the merge with the final JSON reply. That reply must still be exactly the one JSON object the system instructions describe, never prose: a section left unaddressed is reported inside it, by listing '{section_name}' in unrevised_sections and naming it as unaddressed in the summary."
        ),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecFoldSectionBudget {
    pub(super) section: String,
    pub(super) bytes: usize,
    pub(super) delta_bytes: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecFoldOverBudget {
    pub(super) sections: Vec<SpecFoldSectionBudget>,
    /// Counted section-body bytes; generated chair-rulings bytes are excluded so
    /// budgets compare substantive fold content consistently.
    pub(super) total_bytes: usize,
    pub(super) raw_bytes: usize,
    pub(super) exempt_bytes: usize,
    pub(super) exempt_sections: Vec<String>,
    pub(super) ceiling_bytes: usize,
    pub(super) recovered_bytes: Option<usize>,
    pub(super) candidate_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpecFoldBudgetAction {
    Accept,
    Reask(SpecFoldOverBudget),
    Park(SpecFoldOverBudget),
}

pub fn serialized_spec_fold_bytes(document_json: &str) -> usize {
    serde_json::from_str::<Value>(document_json)
        .ok()
        .and_then(|document| serde_json::to_string_pretty(&document).ok())
        .map_or(document_json.len(), |document| document.len())
}

/// Slugging a subject key into an attempt id is not injective: every
/// non-alphanumeric character becomes '-', so distinct keys such as
/// 'architecture contract' and 'architecture-contract' slug to identical text.
/// The first request's attempt then occupies the shared id, the store's strict
/// first-write guard preserves it, and every later request that slugs to the
/// same text stays pending forever - a permanent merge stall while the drive
/// keeps reporting healthy passes. Suffix the id with a short fingerprint of
/// the RAW key so each distinct subject mints a distinct id while the slug
/// keeps the id human-readable. Subject-less ids are already structurally
/// unique per consult, phase, round, and attempt number, so they keep their
/// historical shape.
pub fn subject_fingerprint_suffix(subject_key: &str) -> String {
    if subject_key.is_empty() {
        return String::new();
    }
    let hash = blake3::hash(subject_key.as_bytes());
    format!("-{}", &hash.to_hex().as_str()[..8])
}

pub fn split_route_key(route_key: &str) -> Result<(&str, &str), ManagerOpError> {
    let (provider, model) = route_key.split_once('/').ok_or_else(|| {
        ManagerOpError::invalid(format!(
            "route key has no provider/model boundary: {route_key}"
        ))
    })?;
    if provider.is_empty() || model.is_empty() {
        return Err(ManagerOpError::invalid(format!(
            "route key has an empty provider or model: {route_key}"
        )));
    }
    Ok((provider, model))
}

pub fn frozen_attempt_route_key(attempt: &LlmAttemptRecord) -> Option<String> {
    let metadata = attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    if let Some(route_key) = metadata.as_ref().and_then(|metadata| {
        metadata
            .get("routeKey")
            .or_else(|| metadata.get("route_key"))
            .and_then(Value::as_str)
            .filter(|route| !route.trim().is_empty())
    }) {
        return Some(route_key.to_owned());
    }
    frozen_attempt_route_key_from_payload(&attempt.send_payload_json)
}

pub fn frozen_attempt_route_key_from_payload(payload_json: &str) -> Option<String> {
    let payload: Value = serde_json::from_str(payload_json).ok()?;
    let model = payload.get("model")?;
    let provider = model
        .get("provider")
        .or_else(|| model.get("providerID"))?
        .as_str()?;
    let model = model
        .get("model")
        .or_else(|| model.get("modelID"))?
        .as_str()?;
    Some(format!("{provider}/{model}"))
}

pub fn route_selection_exhausted(error: &str) -> bool {
    // A temporary refusal belongs to the durable wait. Treating routes as
    // exhausted can skip the seat or fail the phase.
    if prefrontal_base::routing_wait::RoutingWait::select_for_review(error, 0, None).is_some() {
        return false;
    }
    // A routing/v1 refusal is read by its code, never its wording.
    if let Some(refusal) = prefrontal_base::routing_cooldown::v1_select_refusal(error) {
        return refusal.code == cortexkit_role_routing::errors::RefusalCode::NoRoute;
    }
    let error = error.to_ascii_lowercase();
    error.contains("no admissible route")
        || error.contains("no route")
        || error.contains("routes exhausted")
        || error.contains("no model route")
}

/// Only a provider's permanent verdict forbids a same-input merge retry. Decoder
/// refusals also use `permanent`, but their ladder may ask for corrected content.
/// Account exhaustion is not a request-shape defect: it follows the account-limit
/// retry/cooldown policy instead of this no-replay rule.
pub fn spec_merge_request_is_permanently_refused(error_json: Option<&str>) -> bool {
    let Some(error) = error_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok()) else {
        return false;
    };
    if is_runner_resume_refusal(&error) {
        return false;
    }
    let provider = error.get("provider").unwrap_or(&error);
    provider.get("class").and_then(Value::as_str) == Some("permanent")
        && provider
            .get("provider_code")
            .or_else(|| provider.get("code"))
            .or_else(|| error.get("code"))
            .and_then(Value::as_str)
            != Some("account_limit_exhausted")
        && (error.get("provider").is_some() || provider.get("provider_code").is_some())
}

pub fn phase_attempts(snapshot: &ConsultSnapshot, phase: ConsultPhase) -> Vec<&LlmAttemptRecord> {
    snapshot
        .attempts
        .iter()
        .filter(|attempt| attempt.phase == phase)
        .collect()
}

pub fn apply_execution_clamps(plan: &mut ClassifiedPlan, clamps: &mut Vec<String>) {
    if matches!(plan.evidence_mode.as_str(), "independent" | "hybrid") {
        clamps.push(format!("evidence_mode:{}->shared", plan.evidence_mode));
        plan.evidence_mode = "shared".to_string();
        plan.gather = true;
    }
    if plan.execution_mode != "vocabulary-restricted" {
        clamps.push(format!(
            "execution_mode:{}->vocabulary-restricted",
            plan.execution_mode
        ));
        plan.execution_mode = "vocabulary-restricted".to_string();
    }
}

/// Format the observability line emitted when the append-guarded fold refuses to
/// rewrite a settled section. Names the campaign, round, and section so the rule
/// can be tuned from the logs.
pub fn spec_fold_suppression_log_line(campaign_id: &str, round: i64, section: &str) -> String {
    format!(
        "[{PREFRONTAL_MODULE_ID}] spec fold suppressed rewrite of settled section '{section}' (campaign {campaign_id}, round {round})"
    )
}

pub fn spec_fold_shrink_suppression_log_line(
    campaign_id: &str,
    round: i64,
    refusal: &SpecShrinkSuppression,
) -> String {
    format!(
        "[{PREFRONTAL_MODULE_ID}] WARN: spec fold refused destructive replacement of section '{}' (campaign {campaign_id}, round {round}, old_len {}, new_len {}, reason {})",
        refusal.section, refusal.old_len, refusal.new_len, refusal.reason
    )
}

pub fn json_top_level_shape(value: &Value) -> &'static str {
    match value {
        Value::Array(_) => "array",
        Value::Bool(_) => "boolean",
        Value::Null => "null",
        Value::Number(_) => "number",
        Value::Object(_) => "object",
        Value::String(_) => "string",
    }
}

/// Repository-relative path of the published reviewed spec for one campaign. A
/// refire mints under a new campaign id, so each fold gets its own file.
pub fn folded_spec_relative_path(campaign_id: &str) -> String {
    let file_stem = campaign_id
        .chars()
        .map(|character| match character {
            '/' | '\\' | ':' => '_',
            other => other,
        })
        .collect::<String>();
    format!("{SPEC_FOLDED_SPEC_DIRECTORY}/{file_stem}.md")
}

/// Render a fold with one top-level heading per stored section. Authored headings
/// inside each body are nested below that level before the draft parser sees them.
pub fn render_spec_fold_text(document: &SpecDocument) -> String {
    document
        .sections
        .iter()
        .map(|(section, text)| format!("## {section}\n{}", demote_spec_fold_body_headings(text)))
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// Render the folded spec document as the Markdown a slice worker reads. The
/// header states that this document, not the owner's original draft, is the
/// authority, because the review rounds never rewrite the draft file and a
/// worker briefed from it misses every section the panel added or revised.
pub fn render_folded_spec_markdown(
    campaign_id: &str,
    document: &SpecDocument,
    draft_relative: Option<&str>,
) -> String {
    let superseded = draft_relative
        .map(|path| format!("the original draft `{path}`"))
        .unwrap_or_else(|| "the original draft".to_string());
    format!(
        "# Reviewed spec for campaign {campaign_id}\n\nThis is the reviewed spec this campaign's slice plan was cut from: the document folded from the spec review rounds. It supersedes {superseded}, which predates review; do not work from the draft.\n\n{}\n",
        render_spec_fold_text(document).trim_end()
    )
}

/// Publish a minted campaign's folded spec at the top of the checkout its slices
/// are cut from (whose `.cortexkit/prefrontal` is hydrated into each slice
/// worktree) and return its repository-relative path for the slice brief. The file is
/// rewritten (atomically, via a sibling temporary file and rename) whenever its
/// bytes differ from the stored fold, so a campaign that minted before this file
/// existed gets it on its next dispatch. Any failure is returned as a named
/// refusal: a slice is never briefed from the pre-review draft instead.
pub fn publish_folded_spec(
    checkout_top: &str,
    campaign: &CampaignRecord,
) -> Result<String, ManagerOpError> {
    publish_folded_spec_document(checkout_top, campaign, None)
}

pub(super) fn publish_folded_spec_document(
    checkout_top: &str,
    campaign: &CampaignRecord,
    document: Option<&SpecDocument>,
) -> Result<String, ManagerOpError> {
    let relative = folded_spec_relative_path(&campaign.campaign_id);
    let target = prefrontal_core::stored_path::resolve_stored_path(checkout_top).join(&relative);
    let refuse = |reason: String| {
        ManagerOpError {
        code: "spec_folded_spec_unpublished",
        message: format!(
            "spec dispatch refused for campaign {}: cannot publish the reviewed spec to {} ({reason}); slices are never briefed from the pre-review draft",
            campaign.campaign_id,
            target.display()
        ),
    }
    };
    let decoded;
    let document = match document {
        Some(document) => document,
        None => {
            decoded = serde_json::from_str::<SpecDocument>(&campaign.spec_document_json).map_err(
                |error| refuse(format!("the stored spec document is unreadable: {error}")),
            )?;
            &decoded
        }
    };
    if document.sections.is_empty() {
        return Err(refuse(
            "the stored spec document has no sections".to_string(),
        ));
    }
    let draft_relative = campaign.spec_draft_path.as_deref().and_then(|path| {
        Path::new(path)
            .strip_prefix(checkout_top)
            .ok()
            .map(|relative| relative.to_string_lossy().into_owned())
    });
    let body =
        render_folded_spec_markdown(&campaign.campaign_id, document, draft_relative.as_deref());
    if std::fs::read(&target).is_ok_and(|existing| existing == body.as_bytes()) {
        return Ok(relative);
    }
    let directory = target
        .parent()
        .ok_or_else(|| refuse("the target has no parent directory".to_string()))?;
    std::fs::create_dir_all(directory)
        .map_err(|error| refuse(format!("cannot create {}: {error}", directory.display())))?;
    let temporary = directory.join(format!(".spec-publish-{}.tmp", mint_uuid_like()));
    let written = (|| {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        std::io::Write::write_all(&mut file, body.as_bytes())?;
        prefrontal_core::write_ledger::credit(
            prefrontal_core::write_ledger::Domain::Artifacts,
            &campaign.campaign_id,
            body.len() as u64,
            body.len() as u64,
        );
        file.sync_all()?;
        std::fs::rename(&temporary, &target)
    })();
    if let Err(error) = written {
        let _ = std::fs::remove_file(&temporary);
        return Err(refuse(error.to_string()));
    }
    Ok(relative)
}
