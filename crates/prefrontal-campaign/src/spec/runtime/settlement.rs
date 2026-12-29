//! Spec settlement.

use super::*;
use crate::consult::runtime::StagedConsultOutput;
use prefrontal_base::task_lifecycle::work_settlement_items::{
    settlement_off_runtime, with_document_rollback, SettlementPhase,
};
use prefrontal_core::campaign::types::SpecFailureNotice;
use prefrontal_core_store::spec_status::{SpecStatusCampaign, SpecStatusDispatch};

fn spec_status_dispatch_row(task: &SpecStatusDispatch) -> Value {
    let terminal = is_terminal_state_token(&task.public_state);
    let task_state = task
        .outcome
        .as_deref()
        .filter(|outcome| terminal && matches!(*outcome, "rejected" | "cancelled"))
        .unwrap_or(&task.public_state);
    let scores = task
        .work_quality
        .filter(|_| terminal)
        .map(|work_quality| json!({ "workQuality": work_quality }));
    let mut dispatch = json!({
        "backgroundTaskId": task.task_id,
        "taskState": task_state,
        "scores": scores,
    });
    if let Some(session_id) = &task.session_id {
        dispatch["workerSessionId"] = json!(session_id);
    }
    if matches!(task_state, "rejected" | "cancelled" | "error") {
        let reason = task
            .notes
            .as_deref()
            .and_then(|notes| notes.lines().next())
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .or(task.last_error.as_deref());
        if let Some(reason) = reason {
            dispatch["failureReason"] = json!(render_failure_detail(reason));
        }
    }
    dispatch
}

impl CampaignService {
    /// Catch up a cancelled slice without accepting or scoring its stopped worker.
    /// A replacement supplies a captured delivery to verify in the campaign's
    /// integration history. Manual work is an explicit owner attestation.
    pub async fn spec_settle_outside_graph(
        &self,
        ports: &dyn CampaignPorts,
        params: &Value,
        context: &prefrontal_core::work_graph::types::WorkSettlementContext,
        idempotency_key: String,
        expected_state_version: i64,
        unscored: bool,
    ) -> Result<Value, ManagerOpError> {
        let campaign_id = context.campaign_id.as_deref().ok_or_else(|| {
            ManagerOpError::invalid("outside completion requires a campaign slice")
        })?;
        let snapshot = ports
            .store()
            .get_consult_snapshot(campaign_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("campaign owner is unavailable"))?;
        let caller = opt_str(params, "evaluatorSessionId")
            .or_else(|| opt_str(params, "evaluator_session_id"));
        if caller.is_none() || caller != snapshot.consult.caller_session {
            return Err(ManagerOpError { code: "settle_slice_not_owner", message: "Only the campaign owner can settle a cancelled slice completed outside the graph; ask that owner to settle it with merged_ref and notes.".into() });
        }
        let campaign = ports
            .store()
            .get_campaign(campaign_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("campaign is unavailable"))?;
        if snapshot.consult.phase.is_terminal() || campaign.phase.is_terminal() {
            return Err(ManagerOpError {
                code: "settle_slice_campaign_closed",
                message: format!(
                    "Campaign {campaign_id} is closed; refire it with work spec to track new work."
                ),
            });
        }
        let item = ports
            .store()
            .get_item(&context.item_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("unknown work item"))?;
        let role = ports
            .store()
            .work_item_campaign(&context.item_id)
            .map_err(ManagerOpError::store)?
            .and_then(|(_, _, role)| role);
        if role.as_deref().is_none_or(|role| {
            !role.strip_prefix('s').is_some_and(|suffix| {
                !suffix.is_empty() && suffix.chars().all(|c| c.is_ascii_digit())
            })
        }) {
            return Err(ManagerOpError::invalid(
                "outside completion applies only to cancelled campaign slices",
            ));
        }
        let notes = opt_str(params, "notes").filter(|notes| !notes.trim().is_empty())
            .ok_or_else(|| ManagerOpError::invalid("settling outside work requires notes naming that work or explaining the owner's manual completion"))?;
        let requested = opt_str(params, "merged_ref")
            .filter(|reference| !reference.trim().is_empty())
            .ok_or_else(|| {
                ManagerOpError::invalid(
                    "outside completion requires merged_ref on the campaign integration branch",
                )
            })?;
        let replaced_by = opt_str(params, "replaced_by");
        let branch = prefrontal_base::worktree::campaign_branch(
            &context.repo_path,
            context.integration_ref.as_deref(),
        )
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })?;
        let tip = prefrontal_base::worktree::campaign_branch_tip(&context.repo_path, &branch)
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })?;
        prefrontal_base::worktree::require_campaign_merge(
            &context.repo_path,
            &context.item_id,
            &requested,
            &branch,
            &tip,
        )
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })?;
        let merged = prefrontal_base::worktree::repository_ref_sha(&context.repo_path, &requested)
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        let mut provenance = merged.clone();
        let mut receipt = None;
        let mut base = merged.clone();
        let mut accepted = None;
        let attribution;
        if let Some(replacement) = replaced_by.as_deref() {
            if replacement == context.item_id || !replacement.starts_with("wi") {
                return Err(ManagerOpError::invalid(
                    "replaced_by must name another work item with a captured delivery",
                ));
            }
            let source = ports
                .store()
                .settlement_context(replacement)
                .map_err(ManagerOpError::store)?;
            let source_task_id = source.execution_task_id.as_deref().ok_or_else(|| ManagerOpError::invalid("replaced_by has no captured delivery; omit it only for owner-attested manual work"))?;
            let task = ports
                .store()
                .get_task(source_task_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError::invalid("replacement execution is missing"))?;
            let result = ports
                .store()
                .get_result(source_task_id)
                .map_err(ManagerOpError::store)?
                .filter(|result| {
                    prefrontal_base::delivery::current_run_delivery(
                        result,
                        task.started_at.unwrap_or(task.time_created),
                    )
                })
                .ok_or_else(|| {
                    ManagerOpError::invalid("replaced_by has no current captured delivery")
                })?;
            let recorded = prefrontal_base::delivery::work_surface_delivery_header(
                result.result_text.as_deref(),
            );
            provenance = recorded["sha"]
                .as_str()
                .filter(|sha| !sha.trim().is_empty())
                .map(str::to_owned)
                .ok_or_else(|| {
                    ManagerOpError::invalid("replaced_by captured delivery has no commit SHA")
                })?;
            let worktree: prefrontal_base::worktree::TaskWorktree = source
                .execution_worktree_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .ok_or_else(|| {
                    ManagerOpError::invalid("replaced_by has no captured worktree provenance")
                })?;
            if prefrontal_base::worktree::discover_git_common_directory(Path::new(
                &source.repo_path,
            ))
            .map_err(ManagerOpError::invalid)?
                != prefrontal_base::worktree::discover_git_common_directory(Path::new(
                    &context.repo_path,
                ))
                .map_err(ManagerOpError::invalid)?
            {
                return Err(ManagerOpError::invalid("replaced_by belongs to another repository; use a delivery in the campaign repository"));
            }
            base.clone_from(&worktree.base_sha);
            let completed = ports
                .store()
                .completed_settlement(replacement, source.execution_generation)
                .map_err(ManagerOpError::store)?;
            // Later commits may edit the replacement's files. Verify at the
            // recorded merge only if it is in the requested commit's history.
            let mut comparison_ref = merged.as_str();
            if let Some(recorded) = &completed {
                if recorded.integrated
                    && prefrontal_base::worktree::is_ancestor(
                        &context.repo_path,
                        &recorded.resolved_merged_ref,
                        &merged,
                    )
                    .map_err(|error| ManagerOpError {
                        code: error.code,
                        message: error.message,
                    })?
                {
                    comparison_ref = &recorded.resolved_merged_ref;
                }
            }
            let integration_ref = format!("refs/heads/{branch}");
            let verified = prefrontal_base::worktree::verify_and_apply_git_effect(prefrontal_base::worktree::VerifyAndApplyGitEffectInput {
                repo_path: &context.repo_path, merged_ref: comparison_ref, expected_integration_head: &tip,
                git_effect_policy: prefrontal_base::worktree::GitEffectPolicy::VerifyOnly,
                left_out: &[], merged_with_changes: &[], superseded_branch: None,
                idempotency_key: &idempotency_key, integration_ref: Some(&integration_ref),
                delivery_tip: Some(&provenance), delivery_base: Some(&base),
            }).map_err(|error| {
                // Containment reports these fields only when the delivery tip
                // is already in the comparison commit's history.
                let remedy = if completed.is_none() && error.detail.as_ref().is_some_and(|detail| detail.get("changed_later").is_some()) {
                    format!("If these files were changed after {replacement} was merged, there are two ways. Settle {replacement} first and then retry this call: its recorded merge then counts. Or leave out replaced_by and name {replacement} in the notes: the slice is then recorded on your word.")
                } else {
                    "Merge that delivery into the campaign branch, then retry settle.".into()
                };
                ManagerOpError { code: "replacement_not_integrated", message: format!("replaced_by {replacement} is not contained at merged_ref {requested}: {}. {remedy}", error.message) }
            })?;
            receipt = verified.git_receipt;
            attribution = format!("replaced_by: {replacement}; captured delivery {provenance}");
            accepted = Some((source_task_id.to_string(), worktree));
        } else {
            attribution = "owner attested; no captured delivery".to_string();
        }
        let base_tree =
            prefrontal_base::worktree::commit_tree(&context.repo_path, &base).map_err(|error| {
                ManagerOpError {
                    code: error.code,
                    message: error.message,
                }
            })?;
        let head_tree = prefrontal_base::worktree::commit_tree(&context.repo_path, &merged)
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })?;
        let digest = |value: &str| format!("{:x}", Sha256::digest(value.as_bytes()));
        let candidate_identity =
            prefrontal_core::work_graph::types::CandidateIdentityV1::from_identity_fields(
                prefrontal_base::worktree::repository_root(&context.repo_path)
                    .map_err(|error| ManagerOpError::invalid(error.to_string()))?,
                base.clone(),
                base_tree.clone(),
                base,
                base_tree,
                1,
                merged.clone(),
                head_tree,
                digest(item.description.as_deref().unwrap_or_default()),
                digest(item.acceptance_criteria.as_deref().unwrap_or_default()),
                digest(""),
            )
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        let (internal_docs, checkout_hold) = match &accepted {
            Some((task_id, worktree)) => {
                if Path::new(&worktree.path).exists() {
                    prefrontal_base::execution_binding::verify(
                        ports.projects_consumer().as_ref(),
                        ports.store(),
                        worktree,
                        true,
                    )
                    .await?;
                }
                // The replacement may be settled already, so its checkout can be removed at any
                // time. A file missing from a half-removed checkout would look like one its owner
                // deleted, and would be left out. It is held until the files are published, because
                // a file the main checkout has lost meanwhile is copied from it.
                let hold = prefrontal_base::worktree::hold_checkout(&worktree.path);
                let (docs, _) = self.work.prepare_accepted_delivery_internal_docs(
                    Some(task_id.as_str()),
                    &context.item_id,
                    &context.repo_path,
                    hold.as_ref().map(|_| worktree.path.as_str()),
                    &[],
                    false,
                )?;
                (docs, hold)
            }
            None => (None, None),
        };
        let store = Arc::clone(ports.store());
        let item_id = context.item_id.clone();
        let repo_path = context.repo_path.clone();
        // Publishing can wait for another settlement, so it runs on the blocking pool.
        let publish = move || {
            let _checkout_hold = checkout_hold;
            let refused = |refusal: prefrontal_base::internal_docs::DocRefusal| ManagerOpError {
                code: refusal.code,
                message: refusal.message(&repo_path),
            };
            let mut publishing = None;
            let mut worktree_docs = None;
            let mut copied_docs = None;
            let settled = (|| {
                let mut settlement_notes =
                    Some(format!("{notes}\nOutside completion: {attribution}"));
                if let Some(docs) = &internal_docs {
                    let staged = docs.stage_worktree_fallback().map_err(refused)?;
                    publishing = Some(docs.claim_destination().map_err(refused)?);
                    let from_worktree = docs.publish_worktree_fallback(staged).map_err(refused)?;
                    let from_worktree = worktree_docs.insert(from_worktree);
                    let captured = copied_docs.insert(docs.copy().map_err(refused)?);
                    settlement_notes = docs.settlement_notes(settlement_notes);
                    settlement_notes = captured.settlement_notes(settlement_notes);
                    settlement_notes = from_worktree.settlement_notes(settlement_notes);
                }
                store
                    .settle_work_item(&SettleWorkItemInput {
                        scorer_agent_id: None,
                        item_id,
                        execution_generation: None,
                        idempotency_key,
                        expected_state_version,
                        merged_ref: merged,
                        provenance_ref: provenance,
                        outside_graph: true,
                        replaced_by,
                        git_receipt: receipt,
                        integrated: true,
                        accepted_ref: None,
                        left_out: vec![],
                        merged_with_changes: vec![],
                        candidate_identity,
                        work_quality: None,
                        unscored,
                        notes: settlement_notes,
                        evaluator_session_id: caller,
                        attested_without_declaration: false,
                    })
                    .map_err(ManagerOpError::store)
            })();
            let settled = match settled {
                Ok(mut outcome) => {
                    let retained = [copied_docs, worktree_docs]
                        .into_iter()
                        .flatten()
                        .flat_map(|copied| copied.commit())
                        .collect();
                    outcome.notes = prefrontal_base::internal_docs::notes_with_retained_saves(
                        outcome.notes.take(),
                        retained,
                    );
                    Ok(outcome)
                }
                Err(error) => Err(with_document_rollback(error, [copied_docs, worktree_docs])),
            };
            drop(publishing);
            settled
        };
        let outcome =
            settlement_off_runtime(Default::default(), SettlementPhase::Claimed, publish).await??;
        self.work
            .unshipped_settled_work
            .request_if_settlement_in_window(
                ports.store(),
                &context.item_id,
                Some(&outcome.operation_id),
            );
        let mut value = serde_json::to_value(outcome).map_err(ManagerOpError::store)?;
        value["recordedMergedRef"] =
            json!({ "requested": requested, "sha": value["resolvedMergedRef"] });
        self.work
            .attach_settlement_next_action(&context.item_id, &mut value)?;
        Ok(value)
    }

    /// `athena.spec_status`: the joined spec-campaign projection for the Swift
    /// app's workflow view. Read-only: plain store reads, no lease takes, no
    /// health-snapshot wiring. The wire shape is FROZEN in
    /// `.cortexkit/prefrontal/plans/spec-status-wire-fixtures-v1.json`; the rules
    /// recap: camelCase field names; `slices[]` in LADDER ORDER by slice ordinal
    /// (s1, s2, ... s10 after s9); `dispatch` is null until a manager_task row
    /// exists for the slice's dispatch intent; `scores` are null while running
    /// and come from the finalize evaluation row otherwise; `failureReason` is
    /// present ONLY for rejected|cancelled|error (sourced from finalize-reject
    /// notes first line, cancel reason, or task last_error); `updatedAtMs`
    /// (consult) = max(consult row update, newest slice update).
    pub fn spec_runtime_spec_status_query_seam(
        &self,
        ports: &dyn CampaignPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let consults = if let Some(consult_id) = opt_str(&params, "consultId") {
            let consult = ports
                .store()
                .get_spec_status_consult(&consult_id)
                .map_err(|error| ManagerOpError::store(error))?
                .ok_or_else(|| ManagerOpError {
                    code: "not_found",
                    message: format!("spec consult {consult_id} was not found"),
                })?;
            vec![consult]
        } else {
            ports
                .store()
                .list_spec_status_consults(5)
                .map_err(|error| ManagerOpError::store(error))?
        };
        let rows = consults
            .into_iter()
            .map(|consult| self.spec_status_consult_row(ports, &consult))
            .collect::<Result<Vec<_>, ManagerOpError>>()?;
        Ok(render_failure_value(&json!({ "consults": rows })))
    }

    /// Build one consult projection row for `athena.spec_status`. Fields:
    /// `consultId`/`phase`/`round` from the consult row; `updatedAtMs` = max(consult
    /// row update, newest slice update); `draftPath` from campaign.spec_draft_path;
    /// `callerSessionId`/`callerHarness` mirror the consult columns; `displayName`
    /// comes from the matching board-room seat when that durable name exists;
    /// `epic` = the `e`-role work item (null pre-mint); `slices[]` in ladder order.
    pub fn spec_status_consult_row(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Result<Value, ManagerOpError> {
        let campaign = ports
            .store()
            .spec_status_campaign(&consult.consult_id)
            .map_err(ManagerOpError::from)?;
        let validation_only = ports
            .store()
            .get_spec_validation(&consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?
            .is_some_and(|marker| marker.validation_only);
        let draft_path = campaign
            .as_ref()
            .and_then(|campaign| campaign.spec_draft_path.clone());
        // The store resolves the newest minted revision itself: the consult
        // row's round stays -1 for campaigns, so it cannot key the graph. The
        // wire `round` reports the spec rounds consumed (spec_rounds_used).
        let (epic, slices) = match &campaign {
            Some(_) => self.spec_status_graph(ports, &consult.consult_id)?,
            None => (Value::Null, Value::Array(vec![])),
        };
        let escalation_parked = campaign
            .as_ref()
            .is_some_and(SpecStatusCampaign::is_escalation_parked);
        let round = if escalation_parked {
            ports
                .store()
                .list_spec_rounds(&consult.consult_id)
                .map_err(ManagerOpError::store)?
                .last()
                .map(|round| round.round)
                .unwrap_or(consult.round)
        } else {
            campaign
                .as_ref()
                .map_or(consult.round, |campaign| campaign.spec_rounds_used)
        };
        let pending_ask_id = if escalation_parked {
            ports
                .store()
                .list_pending_owner_loop_asks()
                .map_err(|error| ManagerOpError::store(error))?
                .into_iter()
                .rev()
                .find(|ask| ask.asker_session_id == consult.consult_id)
                .map(|ask| ask.request_id)
        } else {
            None
        };
        let mint_wait = owner_loop::spec_owner_mint_wait_for_campaign(
            ports.store().as_ref(),
            &consult.consult_id,
            campaign.as_ref(),
        )
        .map_err(ManagerOpError::store)?;
        let phase = if let Some(wait) = mint_wait.as_ref() {
            wait.phase
        } else if pending_ask_id.is_some() || escalation_parked {
            SpecHoldingReason::EscalationParked.token()
        } else {
            spec_status_phase_token(consult.phase)
        };
        let graph_state = campaign
            .as_ref()
            .map(|campaign| {
                ports
                    .store()
                    .spec_graph_state(&consult.consult_id, campaign.spec_rounds_used)
                    .map_err(ManagerOpError::store)
                    .map(|state| state.map(|state| state.as_str().to_string()))
            })
            .transpose()?
            .flatten();
        // updatedAtMs (consult) = max(consult row update, newest slice update).
        let newest_slice_update = slices
            .as_array()
            .and_then(|slices| {
                slices
                    .iter()
                    .filter_map(|slice| slice.get("updatedAtMs").and_then(Value::as_i64))
                    .max()
            })
            .unwrap_or(0);
        let updated_at_ms = consult.updated_at.max(newest_slice_update);
        let panel_seating = ports
            .store()
            .spec_status_panel(consult)
            .map_err(|error| ManagerOpError::store(error))?
            .as_ref()
            .and_then(crate::consult::runtime::panel_seating_from_spec_status);
        let mut row = json!({
            "consultId": consult.consult_id,
            "phase": phase,
            "round": round,
            "enginePhase": consult.phase.token(),
            "engineRound": consult.round,
            "graphState": graph_state,
            "updatedAtMs": updated_at_ms,
            "draftPath": draft_path,
            "callerSessionId": consult.caller_session,
            "callerHarness": consult.caller_harness,
            "validationOnly": validation_only,
            "epic": epic,
            "slices": slices,
        });
        if let Some(wait) = mint_wait {
            row["waitsFor"] = json!(wait.line);
        }
        if let Some(pending_ask_id) = pending_ask_id {
            row["pendingAskId"] = json!(pending_ask_id);
        }
        if let Some(panel_seating) = panel_seating {
            row["panelSeating"] = json!(panel_seating);
        }
        // Seats retired for the rest of the campaign, with the round each left and
        // why, as recorded on the round's validation row by the aggregator.
        let retired_seats = ports
            .store()
            .list_spec_rounds(&consult.consult_id)
            .map_err(ManagerOpError::store)?
            .iter()
            .filter_map(|round| {
                let validation = serde_json::from_str::<Value>(&round.validation_json).ok()?;
                let retirements = validation
                    .get(crate::spec::panel_carry::SEAT_RETIREMENTS_KEY)?
                    .as_array()?
                    .clone();
                Some(retirements.into_iter().map(move |mut retirement| {
                    retirement["retiredAfterRound"] = json!(round.round);
                    retirement
                }))
            })
            .flatten()
            .collect::<Vec<_>>();
        if !retired_seats.is_empty() {
            row["retiredSeats"] = json!(retired_seats);
        }
        if let Some(ask) =
            AskStore::get_active_for_task(ports.store().as_ref(), &consult.consult_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .filter(|ask| ask.request_id.starts_with("owner-loop-wall-"))
        {
            row["holding"] = json!(ask.question);
            row["statusToken"] = json!(ask.question.lines().next().unwrap_or_default());
        }
        if let Some(display_name) = ports.rooms().board_room_display_name(
            consult.caller_session.as_deref(),
            consult.caller_harness.as_deref(),
        )? {
            row["displayName"] = json!(display_name);
        }
        Ok(row)
    }

    /// Assemble the epic + slice ladder for one spec consult. Slices are in
    /// LADDER ORDER by slice ordinal (s1, s2, ... s10 after s9: numeric-aware
    /// sort on the campaign_role suffix).
    pub fn spec_status_graph(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
    ) -> Result<(Value, Value), ManagerOpError> {
        let items = ports
            .store()
            .spec_status_items(consult_id)
            .map_err(|error| ManagerOpError::store(error))?;
        let epic = items
            .iter()
            .find(|item| item.role == "e")
            .map(|item| {
                json!({
                    "id": item.id,
                    "title": item.title,
                    "status": item.status,
                })
            })
            .unwrap_or(Value::Null);
        let mut slice_items: Vec<_> = items.into_iter().filter(|item| item.role != "e").collect();
        slice_items.sort_by_key(|item| slice_ordinal(&item.role));
        let slices = slice_items
            .into_iter()
            .map(|slice| {
                let updated_at = slice.dispatch.as_ref().map_or(slice.updated_at, |task| {
                    slice.updated_at.max(task.updated_at)
                });
                json!({
                    "id": slice.id,
                    "title": slice.title,
                    "status": slice.status,
                    "updatedAtMs": updated_at,
                    "verifyLeaf": slice.verify_leaf.map(|(id, status)| json!({"id": id, "status": status})),
                    "dispatch": slice.dispatch.as_ref().map(spec_status_dispatch_row),
                })
            })
            .collect();
        Ok((epic, Value::Array(slices)))
    }

    /// Publish a failed spec consult's caller-visible artifact, and its inbox
    /// notice when none is stored yet. The transaction that fails a campaign
    /// files the notice itself; this files it for a campaign that ended without
    /// one.
    pub async fn ensure_spec_failure_report(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        reason: &str,
    ) {
        let folder = self.report_folder(ports, &snapshot.consult).await;
        let report = (|| -> Result<(), ManagerOpError> {
            let facts = self.spec_failure_facts(ports, snapshot)?;
            let output = self
                .stage_spec_failure_report(ports, snapshot, reason, &facts, &folder.path)
                .and_then(StagedConsultOutput::publish);
            let key =
                prefrontal_core_store::inbox::spec_failure_notice_key(&snapshot.consult.consult_id);
            if ports
                .store()
                .inbox_group_f_notice_exists("spec_caller_notice", &key)
                .map_err(ManagerOpError::store)?
            {
                self.note_report_publication(ports, &snapshot.consult.consult_id, output);
                return Ok(());
            }
            let notice = self.spec_failure_notice(ports, snapshot, reason, &facts, output)?;
            ports
                .store()
                .inbox_group_f_notice(
                    "spec_caller_notice",
                    &key,
                    None,
                    &notice.caller_session,
                    &notice.payload,
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
            Ok(())
        })();
        if let Err(error) = report {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: spec terminal publication failed for {}: {}",
                snapshot.consult.consult_id, error.message
            );
        }
    }

    /// Write the report of a campaign that failed before its file was written.
    /// Its owner was told when it failed, so this tells nobody again.
    pub(crate) fn restore_spec_failure_report(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        output_directory: &Path,
    ) -> Result<PathBuf, String> {
        let reason = snapshot
            .consult
            .terminal_reason
            .as_deref()
            .unwrap_or("spec terminal failure");
        let facts = self
            .spec_failure_facts(ports, snapshot)
            .map_err(|error| error.message)?;
        self.stage_spec_failure_report(ports, snapshot, reason, &facts, output_directory)?
            .publish()
    }

    /// The report of a campaign that is about to fail, and its owner's notice, to
    /// be filed in the transaction that fails it. The report stays in a private
    /// folder until that transaction commits. If it can't be written, the notice
    /// names no path.
    pub(super) async fn prepare_spec_failure(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        reason: &str,
    ) -> Result<(Result<StagedConsultOutput, String>, SpecFailureNotice), ManagerOpError> {
        let folder = self.report_folder(ports, &snapshot.consult).await;
        let facts = self.spec_failure_facts(ports, snapshot)?;
        let staged = self.stage_spec_failure_report(ports, snapshot, reason, &facts, &folder.path);
        let output = staged
            .as_ref()
            .map(|staged| staged.output_path().to_path_buf())
            .map_err(Clone::clone);
        let mut notice = self.spec_failure_notice(ports, snapshot, reason, &facts, output)?;
        notice.payload["report_bytes"] = json!(staged
            .as_ref()
            .ok()
            .and_then(StagedConsultOutput::report_bytes));
        Ok((staged, notice))
    }

    fn spec_failure_facts(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<SpecFailureFacts, ManagerOpError> {
        let refire_recovery = self.spec_refire_failure_recovery(ports, &snapshot.consult)?;
        let campaign = ports
            .store()
            .get_campaign(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("terminal spec consult has no campaign"))?;
        let refire_lineage = self.spec_refire_wake_label(ports, &campaign)?;
        let rounds = ports
            .store()
            .list_spec_rounds(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let panel_rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let panel_seating = panel_seating_from_snapshot_round(
            snapshot,
            panel_rounds.iter().find(|round| round.round == 0),
            Some(snapshot.member_verdicts.as_slice()),
        );
        Ok(SpecFailureFacts {
            campaign,
            rounds,
            panel_seating,
            refire_recovery,
            refire_lineage,
        })
    }

    /// Write the report of a failed campaign from what the store holds, without
    /// putting it in place.
    fn stage_spec_failure_report(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        reason: &str,
        facts: &SpecFailureFacts,
        output_directory: &Path,
    ) -> Result<StagedConsultOutput, String> {
        let evidence = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(|error| error.to_string())?
            .iter()
            .filter_map(|record| evidence_record_to_unit(record).ok())
            .collect::<Vec<_>>();
        let current_drift = evidence_drift_context(&snapshot.consult, &evidence);
        let rejected_aggregator_reply = snapshot
            .attempts
            .iter()
            .filter(|attempt| {
                crate::spec::is_spec_aggregator_merge(
                    snapshot.consult.kind,
                    attempt.phase,
                    &attempt.subject_key,
                )
            })
            .filter_map(|attempt| {
                attempt
                    .rejected_text
                    .as_deref()
                    .map(|text| (attempt.created_at, text))
            })
            .max_by_key(|(created_at, _)| *created_at)
            .map(|(_, text)| text);
        stage_spec_failure_output(
            output_directory,
            &snapshot.consult,
            &facts.campaign,
            &facts.rounds,
            reason,
            facts.panel_seating.as_ref(),
            current_drift.as_ref(),
            rejected_aggregator_reply,
            &facts.refire_recovery,
            self.spec_gather_failure_facts(ports, snapshot, reason)
                .as_ref(),
        )
    }

    fn spec_failure_notice(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        reason: &str,
        facts: &SpecFailureFacts,
        output: Result<PathBuf, String>,
    ) -> Result<SpecFailureNotice, ManagerOpError> {
        let (output_path, artifact_write_error) = match output {
            Ok(path) => (Some(path), None),
            Err(error) => (None, Some(error)),
        };
        let refire_recovery = &facts.refire_recovery;
        let transport = campaign_notify_transport(&snapshot.consult);
        let target_is_subagent = snapshot.consult.caller_kind != "primary";
        let (known_sections, unreadable_line) = match spec_document_section_names(&facts.campaign) {
            Ok(sections) => (sections, None),
            Err(line) => (Vec::new(), Some(line)),
        };
        let digest = spec_failure_notify_digest(
            reason,
            &facts.rounds,
            &known_sections,
            facts.panel_seating.as_ref(),
        );
        let digest = match unreadable_line {
            Some(line) => format!("{line}\n{digest}"),
            None => digest,
        };
        let lineage = facts
            .refire_lineage
            .as_deref()
            .map(|label| format!("\n{label}"))
            .unwrap_or_default();
        let wake_text = match output_path.as_ref() {
            Some(path) => system_reminder(&format!(
                "Spec consult {} failed: {}.\n{digest}{lineage}\n{refire_recovery}\nOutput: {}\n{}",
                snapshot.consult.consult_id,
                humanize_spec_terminal_reason(reason),
                path.display(),
                failed_spec_refire_guidance(),
            )),
            None => system_reminder(&format!(
                "Spec consult {} failed: {}.\n{digest}{lineage}\n{refire_recovery}\nThe failure report could not be published.",
                snapshot.consult.consult_id,
                humanize_spec_terminal_reason(reason),
            )),
        };
        let notify_scope = ports
            .store()
            .consult_notify_scope(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let mut payload = json!({
            "scope": notify_scope,
            "campaign_id": snapshot.consult.consult_id,
            "target_session_id": snapshot.consult.caller_session,
            "no_reply": false,
            "transport": transport,
            "target_is_subagent": target_is_subagent,
            "resolve_prompt_context": true,
            "path": output_path.as_ref().map(|path| path.to_string_lossy().into_owned()),
            "artifact_write_error": artifact_write_error,
            "parts": [{ "type": "text", "text": wake_text }],
        });
        if let Some(session) = snapshot.consult.caller_session.as_deref() {
            board_notices::attach_board_notice_metadata(
                &mut payload,
                session,
                &[format!("consult:{}", snapshot.consult.consult_id)],
            );
        }
        Ok(SpecFailureNotice {
            caller_session: snapshot.consult.caller_session.clone().unwrap_or_default(),
            payload,
        })
    }
}

/// What the notice and the report of a failed campaign are built from.
struct SpecFailureFacts {
    campaign: CampaignRecord,
    rounds: Vec<SpecRoundRecord>,
    panel_seating: Option<PanelSeatingSummary>,
    refire_recovery: String,
    refire_lineage: Option<String>,
}

pub fn evidence_statuses(
    records: &[prefrontal_core::consult::EvidenceRecord],
) -> Vec<EvidenceStatus> {
    let seq_by_id = records
        .iter()
        .map(|record| (record.unit_id.as_str(), record.unit_seq))
        .collect::<BTreeMap<_, _>>();
    records
        .iter()
        .map(|record| EvidenceStatus {
            evidence_id: record.unit_id.clone(),
            unit_seq: record.unit_seq,
            superseded_at: record
                .superseded_by
                .as_deref()
                .and_then(|replacement| seq_by_id.get(replacement).copied()),
        })
        .collect()
}

/// Campaign terminal wakes route like verdict-consult wakes: primaries on the
/// live-server transport, subagent callers in-process.
pub fn campaign_notify_transport(
    consult: &prefrontal_core::consult::ConsultRecord,
) -> &'static str {
    if consult.caller_kind != "primary" {
        "in_process"
    } else {
        "live_server"
    }
}

/// Build the campaign terminal-notify payload in the PROMPT shape the plugin
/// executor validates (target_session_id / transport / no_reply / parts).
/// The executor rejects any other shape as invalid_payload, and the caller would
/// never learn that its campaign ended. The campaign metadata fields still ride along because
/// consult_output_path recovers the report path from this payload.
#[allow(clippy::too_many_arguments)]
pub fn campaign_notify_payload(
    store: &AlfonsoCoreStore,
    consult: &prefrontal_core::consult::ConsultRecord,
    campaign_id: &str,
    status: &str,
    publication_status: &str,
    output_path: Option<&str>,
    publication_error: Option<&str>,
    text: &str,
) -> Result<Value, ManagerOpError> {
    let wake_text = match output_path {
        Some(path) => format!("{text}\nOutput: {path}"),
        None => text.to_string(),
    };
    let notify_scope = store
        .consult_notify_scope(&consult.consult_id)
        .map_err(ManagerOpError::store)?;
    let mut payload = json!({
        "scope": notify_scope,
        "target_session_id": consult.caller_session,
        "no_reply": false,
        "transport": campaign_notify_transport(consult),
        "target_is_subagent": consult.caller_kind != "primary",
        "resolve_prompt_context": true,
        "campaign_id": campaign_id,
        "status": status,
        "publication_status": publication_status,
        "parts": [{ "type": "text", "text": system_reminder(&wake_text) }],
    });
    if let Some(session) = consult.caller_session.as_deref() {
        board_notices::attach_board_notice_metadata(
            &mut payload,
            session,
            &[format!("consult:{}", consult.consult_id)],
        );
    }
    // The store's Failed-publication check requires these KEYS to be absent (a
    // null value still counts as present), so they are inserted conditionally.
    if let Some(path) = output_path {
        payload["output_path"] = json!(path);
        payload["path"] = json!(path);
    }
    if let Some(error) = publication_error {
        payload["publication_error"] = json!(render_failure_detail(error));
    }
    Ok(payload)
}

pub fn terminal_failure_reason(reason: &str) -> bool {
    matches!(
        reason,
        "spec_classify_unavailable" | "evidence_starved" | "spec_gather_failed"
    ) || reason.starts_with("draft_invalid")
}

/// Failure artifacts are deliberately not verdict-shaped: a missing provider or empty
/// evidence package is an operational stop, not an opinion a downstream panel can repair.
pub fn terminal_failure_result_json(snapshot: &ConsultSnapshot, reason: &str) -> Value {
    let phase = match reason {
        "spec_classify_unavailable" => ConsultPhase::Classify,
        "evidence_starved" | "spec_gather_failed" => ConsultPhase::Gather,
        reason if reason.starts_with("draft_invalid") => ConsultPhase::Classify,
        _ => unreachable!("terminal_failure_reason filters the supported codes"),
    };
    let provider_error = phase_attempts(snapshot, phase)
        .last()
        .and_then(|attempt| attempt.error_json.as_deref())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or_else(|| {
            json!({
                "code": if reason == "evidence_starved" {
                    "gather_completed_empty"
                } else {
                    "attempts_exhausted"
                }
            })
        });
    if let Some(detail) = reason.strip_prefix("draft_invalid") {
        let detail = detail.trim_start_matches(':').trim();
        return json!({
            "failure": {
                "code": "draft_invalid",
                "what_failed": if detail.is_empty() {
                    "The spec draft failed validation before classification.".to_string()
                } else {
                    format!("The spec draft failed validation before classification: {detail}")
                },
                "what_to_fix": format!(
                    "Correct the draft file (YAML front matter plus the required section grammar). Validation detail: {detail}.",
                ),
                "how_to_refire": format!(
                    "After fixing the named draft validation problem ({detail}), refire work(action=\"spec\", draft=<absolute draft path>).",
                ),
                "provider_error": provider_error,
            }
        });
    }
    let (what_failed, what_to_fix, how_to_refire) = match reason {
        "spec_classify_unavailable" => (
            "The requested spec classifier was unavailable after all retry routes failed.",
            "Restore the provider credential or route reported below.",
            "Refire work(action=\"spec\", draft=<absolute draft path>) after the provider is healthy.",
        ),
        "spec_gather_failed" => (
            "The evidence gatherer's session failed before it collected any evidence. Short runner outages, such as a restart, are retried automatically, so this failure lasted past them.",
            "Fix the cause the runner error below names (an account, a model or the runner itself).",
            "Refire work(action=\"spec\", draft=<absolute draft path>) once the runner is healthy.",
        ),
        "evidence_starved" if snapshot.consult.kind == ConsultKind::Spec => (
            "The gatherer finished but found no repository evidence for this draft.",
            "Each file or citation it tried is listed below with the reason it gave nothing. Cite repository files by path, such as `src/store.rs` or `src/store.rs:40-80`. A symbol name alone, an ignored file or another repository's commit can't be read.",
            "Refire work(action=\"spec\", draft=<absolute draft path>) after editing the draft, or name the files in the prompt's front matter as `evidence: { include: [...] }`.",
        ),
        "evidence_starved" => (
            "Round-zero gathering produced zero evidence units for files named by the request.",
            "Repair the gatherer error and confirm it can read the named files.",
            "Refire the consult after the gatherer can collect evidence.",
        ),
        _ => unreachable!("terminal_failure_reason filters the supported codes"),
    };
    json!({
        "failure": {
            "code": reason,
            "what_failed": what_failed,
            "what_to_fix": what_to_fix,
            "how_to_refire": how_to_refire,
            "provider_error": provider_error,
        }
    })
}

pub fn humanize_spec_terminal_reason(reason: &str) -> String {
    render_failure_detail(reason).replace('_', " ")
}

pub fn render_json_block(raw: &str) -> String {
    serde_json::from_str::<Value>(raw)
        .and_then(|value| serde_json::to_string_pretty(&value))
        .unwrap_or_else(|_| raw.to_string())
}

/// Render text without letting section-authored headings or fences become part
/// of the surrounding report structure. Ordinary Markdown stays readable; only
/// text containing a heading or fence is wrapped in a longer safe fence.
pub fn render_spec_report_text(text: &str) -> String {
    let needs_fence = text.lines().any(|line| {
        let indentation = line.len() - line.trim_start_matches(' ').len();
        if indentation > 3 {
            return false;
        }
        let content = &line[indentation..];
        let heading_hashes = content
            .chars()
            .take_while(|character| *character == '#')
            .count();
        let is_heading = (1..=6).contains(&heading_hashes)
            && content
                .chars()
                .nth(heading_hashes)
                .map_or(true, char::is_whitespace);
        let marker = content.chars().next();
        let marker_count = marker
            .filter(|marker| *marker == '`' || *marker == '~')
            .map(|marker| {
                content
                    .chars()
                    .take_while(|character| *character == marker)
                    .count()
            })
            .unwrap_or_default();
        is_heading || marker_count >= 3
    });
    if !needs_fence {
        return text.to_string();
    }

    // A Markdown fence closes only on a line with the same marker and at least
    // the opener's length. Exceed every embedded fence run so code blocks and
    // headings stay section text, even when the section uses both fence markers.
    let embedded_run = text.lines().fold(0, |maximum, line| {
        let indentation = line.len() - line.trim_start_matches(' ').len();
        if indentation > 3 {
            return maximum;
        }
        let content = &line[indentation..];
        let marker = content.chars().next();
        let count = marker
            .filter(|marker| *marker == '`' || *marker == '~')
            .map(|marker| {
                content
                    .chars()
                    .take_while(|character| *character == marker)
                    .count()
            })
            .unwrap_or_default();
        maximum.max(count)
    });
    let fence = std::iter::repeat('`')
        .take(3.max(embedded_run + 1))
        .collect::<String>();
    format!(
        "{fence}\n{text}{}{fence}",
        if text.ends_with('\n') { "" } else { "\n" }
    )
}

pub fn render_spec_document_report(document: &SpecDocument) -> String {
    let mut output = format!("Schema: {}", document.schema);
    if !document.validation_notes.is_empty() {
        output.push_str(&format!(
            " · validation notes: {}",
            document.validation_notes.len()
        ));
        for (index, note) in document.validation_notes.iter().enumerate() {
            output.push_str(&format!("\n\nValidation note {}:\n\n", index + 1));
            output.push_str(&render_spec_report_text(note));
        }
    }
    for (section, text) in &document.sections {
        output.push_str(&format!("\n\n### {section}\n\n"));
        output.push_str(&render_spec_report_text(text));
    }
    output
}

pub fn render_spec_document_report_json(raw: &str) -> String {
    match serde_json::from_str::<SpecDocument>(raw) {
        Ok(document) => render_spec_document_report(&document),
        Err(error) => format!(
            "The stored folded spec document could not be decoded ({error}); preserving its recorded value:\n\n```json\n{}\n```",
            render_json_block(raw)
        ),
    }
}

pub fn render_spec_clarifications_report(raw: &str) -> String {
    let clarifications = match serde_json::from_str::<Vec<Value>>(raw) {
        Ok(clarifications) if clarifications.is_empty() => {
            return "No clarifications or assumptions were recorded.".to_string();
        }
        Ok(clarifications) => clarifications,
        Err(error) => {
            return format!(
                "The recorded clarifications could not be decoded ({error}); preserving their recorded value:\n\n```json\n{}\n```",
                render_json_block(raw)
            );
        }
    };

    let mut output = Vec::new();
    for (index, entry) in clarifications.iter().enumerate() {
        let kind = entry["kind"].as_str().unwrap_or("clarification");
        output.push(format!("### {} {}", kind, index + 1));
        if let Some(ask_id) = entry["ask_id"].as_str() {
            output.push(format!("Ask ID: {ask_id}"));
        }
        if let Some(recorded_at) = entry["recorded_at"].as_i64() {
            output.push(format!("Recorded at: {recorded_at}"));
        }
        for (field, label) in [
            ("question", "Question"),
            ("answer", "Answer"),
            ("text", "Assumption"),
            ("reason", "Reason"),
        ] {
            if let Some(value) = entry[field].as_str() {
                output.push(format!("{label}:\n\n{}", render_spec_report_text(value)));
            }
        }
        if let Some(fields) = entry.as_object() {
            for (field, value) in fields {
                if matches!(
                    field.as_str(),
                    "kind" | "ask_id" | "recorded_at" | "question" | "answer" | "text" | "reason"
                ) {
                    continue;
                }
                let rendered_value = value
                    .as_str()
                    .map(render_spec_report_text)
                    .unwrap_or_else(|| value.to_string());
                output.push(format!("{field}:\n\n{rendered_value}"));
            }
        }
    }
    output.join("\n\n")
}

/// A terminal reason is seat-shaped when seating IS the cause. Only then may
/// seating lead a report or wake: for every other terminal (cap reached,
/// non-converged) a leading "only 3 of 4 seats" histogram reads as causation,
/// and both operators who saw it chased the seating while a tolerated-by-design
/// size_reduced sat beside the actual predicate.
pub fn spec_terminal_reason_is_seat_shaped(reason: &str) -> bool {
    matches!(
        reason,
        "spec_panel_exhausted" | "aggregator_no_surviving_panel" | "panel_diversity_unmeetable"
    )
}

/// The actual terminal predicate, stated with its numbers when they exist:
/// spec_round_failed means the round cap was reached while findings still
/// blocked, so say that instead of leaving the reader to reconstruct it.
pub fn spec_terminal_predicate(
    reason: &str,
    rounds: &[SpecRoundRecord],
    known_sections: &[String],
) -> String {
    if reason == "spec_round_failed" {
        if let Some(round) = rounds.last() {
            let blocking = render_spec_round_blocking(round, known_sections);
            return format!(
                "round cap reached at round {} with blocking {blocking} still open",
                round.round
            );
        }
    }
    if reason == GATHER_NONE_SUCCEEDED_TRIGGER {
        return "no gather succeeded, so the review ran on the frozen included files alone, and with the owner loop off there is no owner decision to mint on; refire with the owner loop on, or once a gather can run".to_string();
    }
    humanize_spec_terminal_reason(reason)
}

pub fn spec_failure_notify_digest(
    reason: &str,
    rounds: &[SpecRoundRecord],
    known_sections: &[String],
    panel_seating: Option<&PanelSeatingSummary>,
) -> String {
    let predicate = render_failure_detail(&spec_terminal_predicate(reason, rounds, known_sections));
    let report_summary = match rounds.last() {
        Some(round) => format!(
            "Terminal: {predicate}.\nFailure report includes the finding-count trajectory through round {} and that round's findings.",
            round.round
        ),
        None => format!("Failure report records {predicate} before any spec round completed."),
    };
    match panel_seating.and_then(|seating| seating.shortfall_text.as_deref()) {
        Some(shortfall) if spec_terminal_reason_is_seat_shaped(reason) => {
            format!("{shortfall}\n{report_summary}")
        }
        Some(shortfall) => format!("{report_summary}\n(Seating diagnostics: {shortfall})"),
        None => report_summary,
    }
}

/// Raw blocking-finding count for one round, or None when the stored counter
/// cannot be read. Workflow gates deliberately use this raw count; clustering is
/// only for the report surfaces below.
pub fn spec_round_blocking(round: &SpecRoundRecord) -> Option<u64> {
    serde_json::from_str::<Value>(&round.finding_counts_json)
        .ok()?
        .get("blocking")?
        .as_u64()
}

/// The campaign's stored folded spec document, or a `corrupt` refusal when its JSON
/// does not decode. Operations that act on the fold (mint, synthesis, slice-plan
/// re-asks, owner fold decisions) read it through here. An empty document in place
/// of an unreadable one would mint without the fold's append-only fences or ask a
/// model about a blank spec, so the operation is refused instead.
pub fn stored_spec_document(campaign: &CampaignRecord) -> Result<SpecDocument, ManagerOpError> {
    serde_json::from_str::<SpecDocument>(&campaign.spec_document_json)
        .map_err(|error| ManagerOpError::corrupt(format!("spec document: {error}")))
}

/// Normalized (trimmed, lowercase, non-empty) section names of one spec document.
pub fn spec_section_names(document: &SpecDocument) -> Vec<String> {
    document
        .sections
        .keys()
        .map(|section| section.trim().to_ascii_lowercase())
        .filter(|section| !section.is_empty())
        .collect()
}

/// Normalized section names of the campaign's stored document. When the document does
/// not decode, the error is the line that says so, for the report or reply that would
/// otherwise attribute findings and rulings as though the document had no sections.
pub fn spec_document_section_names(campaign: &CampaignRecord) -> Result<Vec<String>, String> {
    stored_spec_document(campaign)
        .map(|document| spec_section_names(&document))
        .map_err(|error| spec_document_unreadable_line(&error.message))
}

/// The line naming an unreadable stored spec document, followed by the parser error.
pub fn spec_document_unreadable_line(error: &str) -> String {
    format!(
        "{} {error}",
        prefrontal_base::athena_render::SPEC_DOCUMENT_UNREADABLE_LINE
    )
}

/// Section names for a report, with the unreadable-document line to put in front of
/// the findings when the stored document does not decode. The report then clusters
/// findings against no known sections, and the line says why.
pub fn spec_report_section_names(campaign: &CampaignRecord) -> (Vec<String>, String) {
    match spec_document_section_names(campaign) {
        Ok(sections) => (sections, String::new()),
        Err(line) => (Vec::new(), format!("{line}\n\n")),
    }
}

pub fn spec_round_distinct_blocking(
    round: &SpecRoundRecord,
    known_sections: &[String],
) -> Option<u64> {
    let raw = spec_round_blocking(round)?;
    let findings = serde_json::from_str::<Vec<SpecFinding>>(&round.findings_json).ok()?;
    let raw_from_findings =
        u64::try_from(findings.iter().filter(|finding| finding.blocking).count()).ok()?;
    // A legacy or corrupt counter must remain honest instead of presenting a
    // partially decoded set as a new distinct count.
    if raw_from_findings != raw {
        return None;
    }
    u64::try_from(
        cluster_blocking_findings(&findings, known_sections.iter().map(String::as_str)).len(),
    )
    .ok()
}

pub fn render_spec_round_blocking(round: &SpecRoundRecord, known_sections: &[String]) -> String {
    match (
        spec_round_distinct_blocking(round, known_sections),
        spec_round_blocking(round),
    ) {
        (Some(distinct), Some(raw)) => format!("{distinct} ({raw} raw)"),
        (_, Some(raw)) => raw.to_string(),
        _ => "unknown".to_string(),
    }
}

pub fn render_spec_round_ledger(round: &SpecRoundRecord, known_sections: &[String]) -> String {
    let owner_guidance = owner_guidance_from_validation(&round.validation_json)
        .iter()
        .map(|entry| {
            format!(
                "  {}",
                render_owner_guidance_disposition(entry).replace('\n', "\n  ")
            )
        })
        .collect::<Vec<_>>();
    let owner_guidance = if owner_guidance.is_empty() {
        String::new()
    } else {
        format!("\n\n  Owner guidance:\n\n{}", owner_guidance.join("\n"))
    };
    format!(
        "- Round {}: blocking {}\n\n  Raw counter record:\n\n  ```json\n{}\n  ```{owner_guidance}",
        round.round,
        render_spec_round_blocking(round, known_sections),
        render_json_block(&round.finding_counts_json),
    )
}

pub fn render_spec_raw_finding(finding: &SpecFinding) -> String {
    let mut rendered = format!(
        "- category: {}\n  blocking: {}\n  section: {}\n  detail: {}",
        finding.category.token(),
        finding.blocking,
        finding.section.as_deref().unwrap_or("(none)"),
        finding.detail
    );
    if finding.detail_is_missing() && !finding.blocking {
        rendered.push_str("\n  review: detail lost; not reviewed");
    }
    if let Some(need) = finding.evidence_need.as_ref() {
        rendered.push_str(&format!(
            "\n  question: {}\n  where: {}",
            need.question, need.where_to_look
        ));
    }
    rendered
}

pub fn render_spec_findings(findings: &[SpecFinding], known_sections: &[String]) -> String {
    let mut entries = Vec::new();
    for cluster in cluster_blocking_findings(findings, known_sections.iter().map(String::as_str)) {
        let primary_index = cluster.member_indexes.iter().copied().fold(
            cluster.member_indexes[0],
            |longest, candidate| {
                if findings[candidate].detail.len() > findings[longest].detail.len() {
                    candidate
                } else {
                    longest
                }
            },
        );
        let primary = &findings[primary_index];
        let sections = if cluster.sections.is_empty() {
            primary.section.as_deref().unwrap_or("(none)").to_string()
        } else {
            cluster
                .sections
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut entry = format!(
            "- category: {}\n  blocking: true\n  section: {}\n  seats: {}/4\n  detail: {}",
            primary.category.token(),
            sections,
            cluster.member_indexes.len(),
            primary.detail,
        );
        let other_details = cluster
            .member_indexes
            .iter()
            .copied()
            .filter(|index| *index != primary_index)
            .map(|index| format!("- {}", findings[index].detail))
            .collect::<Vec<_>>();
        if !other_details.is_empty() {
            entry.push_str(&format!(
                "\n\n  <details>\n  <summary>Other member details ({})</summary>\n\n  {}\n\n  </details>",
                other_details.len(),
                other_details.join("\n  "),
            ));
        }
        entries.push(entry);
    }
    for finding in findings.iter().filter(|finding| !finding.blocking) {
        entries.push(render_spec_raw_finding(finding));
    }
    entries.join("\n")
}

pub fn render_spec_shrink_suppressions(validation: &Value) -> String {
    match spec_shrink_suppressions(validation) {
        None => "not recorded".to_string(),
        Some(refusals) if refusals.is_empty() => "none".to_string(),
        Some(refusals) => refusals
            .iter()
            .map(|refusal| {
                format!(
                    "{} ({} -> {} bytes, {})",
                    refusal.section, refusal.old_len, refusal.new_len, refusal.reason
                )
            })
            .collect::<Vec<_>>()
            .join(", "),
    }
}

/// Render both legacy free-text body diagnostics and structured suppressions.
pub fn render_spec_body_diagnostics(validation: &Value) -> String {
    let Some(entries) = validation
        .get("aggregator_body_diagnostics")
        .and_then(Value::as_array)
    else {
        return "not recorded".to_string();
    };
    if entries.is_empty() {
        return "none".to_string();
    }
    entries
        .iter()
        .filter_map(|entry| {
            if let Some(message) = entry.as_str() {
                return Some(message.to_string());
            }
            Some(format!(
                "{} (body leg {}: {})",
                entry.get("section")?.as_str()?,
                entry.get("leg")?.as_u64()?,
                entry.get("reason")?.as_str()?,
            ))
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Per-round convergence diagnostics name fold-guard suppressions and sections
/// left indicted but unrevised. They also show whether the first round increased
/// or decreased the number of distinct blocking findings.
///
/// The counters exist because the shape of the finding counts alone misleads:
/// a broken matcher and a changed panel can produce the same curve. Each field
/// says what the machinery did, so a reader doesn't have to infer it.
///
/// A first round that raises the number of blocking findings is reported as a
/// warning, because such specs rarely converge. It is never a gate: only the
/// author can judge whether the rest is content that only they can supply.
pub fn render_spec_convergence_diagnostics(
    rounds: &[SpecRoundRecord],
    known_sections: &[String],
) -> String {
    if rounds.is_empty() {
        return "No rounds completed, so no convergence diagnostics were recorded.".to_string();
    }
    let mut lines = Vec::new();
    for round in rounds {
        let validation =
            serde_json::from_str::<Value>(&round.validation_json).unwrap_or(Value::Null);
        let render_list = |key: &str| -> String {
            match validation.get(key).and_then(Value::as_array) {
                None => "not recorded".to_string(),
                Some(items) if items.is_empty() => "none".to_string(),
                Some(items) => items
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(", "),
            }
        };
        lines.push(format!(
            "- Round {}: blocking {} · fold suppressed: {} · indicted but unrevised: {} · body suppressed: {} · shrink refused: {}",
            round.round,
            render_spec_round_blocking(round, known_sections),
            render_list("fold_conflict_suppressed"),
            render_list("indicted_unrevised"),
            render_spec_body_diagnostics(&validation),
            render_spec_shrink_suppressions(&validation),
        ));
    }
    let trajectory_count = |round: &SpecRoundRecord| {
        spec_round_distinct_blocking(round, known_sections).or_else(|| spec_round_blocking(round))
    };
    let first_round_note = match (
        rounds.first().and_then(trajectory_count),
        rounds.get(1).and_then(trajectory_count),
    ) {
        (Some(first), Some(second)) if second > first => Some(format!(
            "The first round RAISED the blocking count ({first} to {second}). Across every spec \
             fire on record with four or more rounds, that shape converged 7% of the time (n=15), \
             against 56% for fires whose first round fell or held (n=45). Treat a rising first \
             round as a signal to fix the draft by hand rather than to spend more rounds: the \
             usual cause is content the panel cannot supply for you."
        )),
        (Some(first), Some(second)) => Some(format!(
            "The first round moved the blocking count from {first} to {second}. Fires with that \
             shape converged 56% of the time on record (n=45): a base rate, not a forecast, and \
             this fire is in the other 44%. A falling first round is weak evidence at best, and \
             says nothing about whether the residue is closable by more rounds."
        )),
        _ => None,
    };
    match first_round_note {
        Some(note) => format!("{}\n\n{note}", lines.join("\n")),
        None => lines.join("\n"),
    }
}

/// The report's account of what the review read at the pinned commit: the
/// frozen include files and the gather's outcome, named apart. "evidence
/// gathered at <head>" over a campaign whose every gather attempt failed told
/// the reader a gather had run when the panel saw the includes alone.
pub fn spec_evidence_snapshot_line(consult: &ConsultRecord, head: &str) -> String {
    let included =
        serde_json::from_str::<Vec<EvidenceIncludeRecord>>(&consult.evidence_includes_json)
            .map(|records| records.iter().filter(|record| record.is_frozen()).count())
            .unwrap_or(0);
    let mut parts = Vec::new();
    if included > 0 {
        parts.push(format!("{included} included files frozen at {head}"));
    }
    if consult.gatherer_failed {
        parts.push("gather: none succeeded".to_string());
    } else if consult.gather_done_at.is_some() {
        parts.push(format!("gather: evidence gathered at {head}"));
    } else {
        parts.push(format!("gather: none recorded; snapshot pinned at {head}"));
    }
    parts.join("; ")
}

pub fn render_spec_evidence_snapshot(
    consult: &ConsultRecord,
    rounds: &[SpecRoundRecord],
    current_drift: Option<&EvidenceDriftContext>,
) -> String {
    let mut lines = vec![consult.evidence_head_sha.as_deref().map_or_else(
        || "evidence snapshot HEAD was not recorded".to_string(),
        |head| spec_evidence_snapshot_line(consult, short_evidence_sha(head)),
    )];
    if let Some(detail) = &consult.evidence_mixed_snapshot {
        lines.push(format!("MIXED SNAPSHOT: {detail}"));
    }
    let mut recorded_drift = BTreeSet::new();
    for round in rounds {
        let drift = serde_json::from_str::<Value>(&round.validation_json)
            .ok()
            .and_then(|validation| {
                validation
                    .get("evidence_drift")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            });
        if let Some(drift) = drift {
            recorded_drift.insert(drift.clone());
            lines.push(format!("- Round {}: {drift}", round.round));
        }
    }
    if let Some(drift) = current_drift.filter(|drift| !recorded_drift.contains(&drift.line)) {
        lines.push(format!("- Current: {}", drift.line));
    }
    lines.join("\n")
}

pub fn render_spec_failure_report(
    consult: &ConsultRecord,
    campaign: &CampaignRecord,
    rounds: &[SpecRoundRecord],
    reason: &str,
    panel_seating: Option<&PanelSeatingSummary>,
    current_drift: Option<&EvidenceDriftContext>,
    rejected_aggregator_reply: Option<&str>,
) -> String {
    let (known_sections, unreadable_note) = spec_report_section_names(campaign);
    // A package refusal carries its facts after a marker. The report states the
    // cause in the terminal reason and gives the facts their own section.
    let (reason, package_facts) =
        match reason.split_once(crate::consult::panel_seating::SPEC_PACKAGE_FACTS_MARKER) {
            Some((lead, raw)) => (lead, serde_json::from_str::<Value>(raw).ok()),
            None => (reason, None),
        };
    let rendered_reason = render_failure_detail(reason);
    let rendered_predicate =
        render_failure_detail(&spec_terminal_predicate(reason, rounds, &known_sections));
    let trajectory = if rounds.is_empty() {
        "No spec rounds completed before termination.".to_string()
    } else {
        let ledger = rounds
            .iter()
            .map(|round| render_spec_round_ledger(round, &known_sections))
            .collect::<Vec<_>>()
            .join("\n\n");
        format!("{unreadable_note}{ledger}")
    };
    let convergence = render_spec_convergence_diagnostics(rounds, &known_sections);
    let evidence_snapshot = render_spec_evidence_snapshot(consult, rounds, current_drift);
    let last_findings = match rounds.last() {
        None => "No completed round findings were recorded.".to_string(),
        Some(round) => match serde_json::from_str::<Vec<SpecFinding>>(&round.findings_json) {
            Ok(findings) if findings.is_empty() => "No findings were recorded in the last round.".to_string(),
            Ok(findings) => format!("{unreadable_note}{}", render_spec_findings(&findings, &known_sections)),
            Err(_) => format!(
                "The last round's findings could not be decoded; preserving their recorded bytes:\n\n```json\n{}\n```",
                round.findings_json
            ),
        },
    };
    // Seating renders under the terminal reason as diagnostics unless the
    // terminal IS seat-shaped; the heading says which, so a shortfall beside a
    // cap-reached terminal stops reading as the cause.
    let mut panel_section = panel_seating.map_or_else(String::new, |seating| {
        let heading = if spec_terminal_reason_is_seat_shaped(reason) {
            "## Panel seating (terminal cause)"
        } else {
            "## Panel seating (diagnostics, not the terminal cause)"
        };
        let detail = seating
            .shortfall_text
            .as_deref()
            .unwrap_or(&seating.summary);
        format!("\n\n{heading}\n\n{detail}")
    });
    if let Some(facts) = package_facts {
        panel_section.push_str(&format!(
            "\n\n## Package facts\n\n```json\n{}\n```",
            serde_json::to_string_pretty(&facts).unwrap_or_else(|_| facts.to_string())
        ));
    }
    let accepted_sections = rounds.last().map_or_else(
        || "No completed round accepted or folded sections.".to_string(),
        |round| {
            format!(
                "```json\n{}\n```",
                render_json_block(&round.accepted_sections_json)
            )
        },
    );
    let rejected_reply_section = rejected_aggregator_reply.map_or_else(String::new, |reply| {
        format!(
            "\n\n## Rejected aggregator reply (raw)\n\nThe store retained the exact producer body for diagnosis:\n\n````text\n{reply}\n````"
        )
    });
    format!(
        "# Spec consult {} failed: {}\n\n## Terminal reason\n\nThe spec campaign stopped because {}.\n\nRecorded terminal reason: `{}`.{}{}{}\n\n## Evidence snapshot\n\n{}\n\n## Finding-count trajectory\n\n{}\n\n## Convergence diagnostics\n\n{}\n\n## Last round findings\n\n{}\n\n## Last accepted or folded sections\n\n{}\n\n## Folded spec document\n\n{}\n\n## Recorded clarifications and assumptions\n\n{}\n",
        consult.consult_id,
        rendered_reason,
        rendered_predicate,
        rendered_reason,
        panel_section,
        spec_failure_recovery_guidance(reason),
        rejected_reply_section,
        evidence_snapshot,
        trajectory,
        convergence,
        last_findings,
        accepted_sections,
        render_spec_document_report_json(&campaign.spec_document_json),
        render_spec_clarifications_report(&campaign.clarifications_json),
    )
}

pub fn failed_spec_refire_guidance() -> &'static str {
    "Refire assembles the accumulated fold automatically: work(action=\"spec\", id=\"<campaign>\", prompt=\"<optional inline rulings and front matter>\"). Prompt front matter accepts rounds (0 for a plan-only refire), integration_ref and evidence: { include: [...] }, which adds files to the inherited evidence list (evidence: { replace: true, include: [...] } replaces it)."
}

pub fn spec_failure_recovery_guidance(reason: &str) -> String {
    match reason {
        "evidence_starved" | "spec_gather_failed" => {
            "\n\nNo panel ran and nothing was reviewed, so a refire starts again from the draft.\n"
                .to_string()
        }
        _ => String::new(),
    }
}

pub fn write_spec_mint_review_output(
    directory: &Path,
    consult: &ConsultRecord,
    campaign: &CampaignRecord,
    rounds: &[SpecRoundRecord],
    lost_nonblocking_details: &[String],
) -> Result<PathBuf, String> {
    std::fs::create_dir_all(directory)
        .map_err(|error| format!("create spec review output directory: {error}"))?;
    let path = directory.join(format!("consult-{}.md", consult.consult_id));
    let (known_sections, unreadable_note) = spec_report_section_names(campaign);
    let findings = rounds.last().map_or_else(
        || "No completed round findings were recorded.".to_string(),
        |round| match serde_json::from_str::<Vec<SpecFinding>>(&round.findings_json) {
            Ok(findings) if findings.is_empty() => "No open findings were recorded.".to_string(),
            Ok(findings) => format!("{unreadable_note}{}", render_spec_findings(&findings, &known_sections)),
            Err(_) => format!(
                "The findings could not be decoded; preserving their recorded bytes:\n\n```json\n{}\n```",
                round.findings_json
            ),
        },
    );
    let lost_detail_report = render_spec_lost_detail_report(lost_nonblocking_details);
    let body = format!(
        "# Spec consult {} review record\n\n## Open findings\n\n{}\n\n{lost_detail_report}## Folded spec document\n\n{}\n",
        consult.consult_id,
        findings,
        render_spec_document_report_json(&campaign.spec_document_json),
    );
    prefrontal_base::tracked_io::write(
        prefrontal_core::write_ledger::Domain::Artifacts,
        "",
        &path,
        body,
    )
    .map_err(|error| format!("write spec review output {}: {error}", path.display()))?;
    Ok(path)
}

pub fn render_spec_lost_detail_report(lost_nonblocking_details: &[String]) -> String {
    if lost_nonblocking_details.is_empty() {
        String::new()
    } else {
        format!("## Lost non-blocking review detail\n\nThese findings do not block mint. Their missing detail was not reviewed; any supplied owner rulings remain in the chair-ruling ledger.\n\n{}\n\n", lost_nonblocking_details.join("\n\n"))
    }
}

fn stage_spec_failure_output(
    output_directory: &Path,
    consult: &ConsultRecord,
    campaign: &CampaignRecord,
    rounds: &[SpecRoundRecord],
    reason: &str,
    panel_seating: Option<&PanelSeatingSummary>,
    current_drift: Option<&EvidenceDriftContext>,
    rejected_aggregator_reply: Option<&str>,
    refire_recovery: &str,
    gather_facts: Option<&Value>,
) -> Result<StagedConsultOutput, String> {
    let staged = StagedConsultOutput::create(output_directory, consult)?;
    let path = staged.staged_path();
    let mut body = render_spec_failure_report(
        consult,
        campaign,
        rounds,
        reason,
        panel_seating,
        current_drift,
        rejected_aggregator_reply,
    );
    if let Some(facts) = gather_facts {
        body.push_str(&format!(
            "\n\n## Gather attempts\n\n```json\n{}\n```\n",
            serde_json::to_string_pretty(facts).unwrap_or_else(|_| facts.to_string())
        ));
    }
    if !refire_recovery.is_empty() {
        body.push_str(&format!(
            "\n\n## Refire source recovery\n\n{refire_recovery}\n"
        ));
    }
    let reports = latest_owner_loop_reports(
        &output_directory.join(format!("consult-{}", consult.consult_id)),
    );
    if !reports.is_empty() {
        body.push_str("\n\n## Owner decision reports\n\n");
        for report in reports {
            body.push_str(&format!("- `{}`\n", report.display()));
        }
    }
    prefrontal_base::tracked_io::write(
        prefrontal_core::write_ledger::Domain::Artifacts,
        "",
        &path,
        body,
    )
    .map_err(|error| format!("write spec failure output {}: {error}", path.display()))?;
    Ok(staged)
}
