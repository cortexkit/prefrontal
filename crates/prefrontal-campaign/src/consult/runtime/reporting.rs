//! Consult reporting.

use super::*;

impl CampaignService {
    pub async fn terminalize_consult(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        terminal_phase: ConsultPhase,
        reason: &str,
        shortfall: Option<Value>,
    ) -> Result<ConsultCasOutcome, ManagerOpError> {
        let quiet = reason == prefrontal_core_store::replaced_computer::CODE;
        let routing_refusal = (terminal_phase == ConsultPhase::Failed)
            .then(|| prefrontal_base::routing_cooldown::terminal_select_request_refusal(reason))
            .flatten();
        let reason = routing_refusal
            .as_ref()
            .map_or(reason, |refusal| refusal.message.as_str());
        // Cancellation and drive failures can end a parent before its synthesis
        // phase. Preserve completed children before publishing that terminal.
        let mut parent_snapshot = None;
        if snapshot.consult.role == ConsultRole::PartitionParent
            && !ports
                .store()
                .list_partition_children(&snapshot.consult.consult_id)
                .map_err(ManagerOpError::store)?
                .is_empty()
        {
            if terminal_phase == ConsultPhase::Failed {
                self.cascade_cancel_partition_children(
                    ports.as_ref(),
                    &snapshot.consult.consult_id,
                )
                .await;
            }
            let mut current = snapshot.clone();
            while current.consult.phase != LifecyclePhase::Synthesize {
                let (from, to) = match current.consult.phase {
                    LifecyclePhase::Plan => (ConsultPhase::Plan, ConsultPhase::AwaitChildren),
                    LifecyclePhase::AwaitChildren => {
                        (ConsultPhase::AwaitChildren, ConsultPhase::Synthesize)
                    }
                    _ => return Ok(ConsultCasOutcome::Lost),
                };
                if matches!(
                    ports
                        .store()
                        .transition_consult(
                            &current.consult.consult_id,
                            from,
                            current.consult.phase_epoch,
                            to,
                            -1,
                            now_ms(),
                        )
                        .map_err(ManagerOpError::store)?,
                    ConsultCasOutcome::Lost
                ) {
                    return Ok(ConsultCasOutcome::Lost);
                }
                current = ports.store().get_consult_snapshot(&current.consult.consult_id)
                    .map_err(ManagerOpError::store)?
                    .ok_or_else(|| ManagerOpError::corrupt("the partitioned consult's record disappeared while its partition results were being saved"))?;
            }
            if current.synthesis_result.is_none() {
                // Saving partition results is a courtesy to the reader. If the
                // rollup cannot be built, the consult still has to end, so the
                // error is logged and the terminal below goes ahead without it.
                match self.partition_parent_result(ports.as_ref(), &current).await {
                    Ok(result) => {
                        if matches!(
                            ports
                                .store()
                                .bank_partition_parent_synthesis(
                                    &current.consult.consult_id,
                                    current.consult.phase_epoch,
                                    &result.to_string(),
                                    now_ms(),
                                )
                                .map_err(ManagerOpError::store)?,
                            FenceOutcome::Lost
                        ) {
                            return Ok(ConsultCasOutcome::Lost);
                        }
                        current = ports.store().get_consult_snapshot(&current.consult.consult_id)
                            .map_err(ManagerOpError::store)?
                            .ok_or_else(|| ManagerOpError::corrupt("the partitioned consult's record disappeared while its partition results were being saved"))?;
                    }
                    Err(error) => tracing::warn!(
                        consult_id = %current.consult.consult_id,
                        reason,
                        error = %error.message,
                        "partition results not saved before the consult ended"
                    ),
                }
            }
            parent_snapshot = Some(current);
        }
        let snapshot = parent_snapshot.as_ref().unwrap_or(snapshot);
        // Finished partitions turn a forced end, a cancel included, into a
        // completed consult, because one finished partition is a usable review.
        // With nothing finished, the end keeps the reason the caller gave, which
        // says more than the rollup's generic one.
        let parent_outcome = parent_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.synthesis_result.as_ref())
            .map(|result| {
                serde_json::from_str::<Value>(&result.result_json)
                    .map(|result| partition_parent_terminal_outcome(&result))
            })
            .transpose()
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?
            .filter(|(phase, _)| *phase == ConsultPhase::Done);
        let (terminal_phase, reason) = parent_outcome
            .as_ref()
            .map(|(phase, reason)| (*phase, reason.as_str()))
            .unwrap_or((terminal_phase, reason));
        let refire_recovery = if terminal_phase == ConsultPhase::Failed {
            self.spec_refire_failure_recovery(ports.as_ref(), &snapshot.consult)?
        } else {
            String::new()
        };
        let result = self.terminal_consult_result(
            ports.as_ref(),
            snapshot,
            terminal_phase,
            reason,
            shortfall,
            routing_refusal.is_some(),
            &refire_recovery,
        )?;
        let expected_phase = ConsultPhase::parse(snapshot.consult.phase.token())
            .ok_or_else(|| ManagerOpError::corrupt("verdict consult has campaign phase"))?;
        let now = now_ms();

        // Partition children never wake the original caller; only the parent notifies.
        if snapshot.consult.role == ConsultRole::PartitionChild {
            let outcome = self
                .terminalize_partition_child(
                    ports.as_ref(),
                    snapshot,
                    terminal_phase,
                    reason,
                    &result,
                    now,
                )
                .await?;
            if matches!(outcome, ConsultCasOutcome::Applied { .. }) {
                self.reclaim_consult_evidence_worktree(&snapshot.consult)
                    .await;
                if let Some(parent_id) = snapshot.consult.parent_consult_id.clone() {
                    self.kick_consult(ports.as_ref(), parent_id);
                }
            }
            return Ok(outcome);
        }

        // The notify intent needs the path or write error before its transaction.
        // Stage the report and diagnostics privately so only the call whose phase
        // transition commits can replace the published files.
        let folder = self.report_folder(ports.as_ref(), &snapshot.consult).await;
        let staged_output = stage_consult_output(
            &folder.path,
            &snapshot.consult,
            &result,
            terminal_phase,
            reason,
        );
        let (output_path, artifact_write_error) = match &staged_output {
            Ok(staged) => (Some(staged.output_path.clone()), None),
            Err(error) => (None, Some(error.clone())),
        };

        let target_is_subagent = snapshot.consult.caller_kind != "primary";
        let transport = if target_is_subagent {
            "in_process"
        } else {
            "live_server"
        };
        // The wake carries a short digest, never the full result header: the header is
        // diagnostics (the consult detail and output file already carry it), and dumping
        // kilobytes of routing metadata into the caller's context buries the outcome.
        // Only when the artifact file could not be written does the full result ride
        // inline, because then it exists nowhere else.
        let panel_notice = consult_panel_refusal_notice(&result, reason, now);
        let notice_reason = panel_notice
            .as_ref()
            .map(|(reason, _)| reason.as_str())
            .unwrap_or(reason);
        let mut digest = panel_notice
            .as_ref()
            .map(|(_, digest)| digest.clone())
            .unwrap_or_else(|| consult_notify_digest(&result));
        if panel_notice.is_some() && output_path.is_some() {
            digest.push_str("\nFull routing rejection list is in the consult output file.");
        }
        for send in unknown_spending_sends(snapshot).iter().chain(
            result["unknownSpendingSends"]
                .as_array()
                .into_iter()
                .flatten(),
        ) {
            use std::fmt::Write as _;
            if let (Some(model), Some(sent)) = (send["model"].as_str(), send["sentAtMs"].as_i64()) {
                let sent = prefrontal_base::clock::iso(sent);
                let _ = write!(digest, "\n{model} gave no answer: its request of {sent} may have gone out, and it was not sent again, so that nobody pays twice.");
            }
        }
        let mint_refusal_correction = if terminal_phase == ConsultPhase::Failed
            && ports
                .store()
                .get_campaign(&snapshot.consult.consult_id)
                .map_err(ManagerOpError::store)?
                .is_none()
        {
            refired_from_from_prompt(&snapshot.consult.prompt_json)
                .map(|source_id| {
                    format!(
                        "\n{}",
                        render_spec_supersession_correction(&source_id, None)
                    )
                })
                .unwrap_or_default()
        } else {
            String::new()
        };
        let wake_text = match output_path.as_ref() {
            Some(path) => format!(
                "{}.\n{digest}{mint_refusal_correction}\n{refire_recovery}\nOutput: {}",
                consult_terminal_label(&snapshot.consult.consult_id, terminal_phase, notice_reason),
                path.display()
            ),
            None => {
                let rendered_result = render_failure_value(&result);
                let unpublished = render_unpublished_consult_result(
                    &rendered_result,
                    artifact_write_error.as_deref(),
                );
                format!(
                    "{}.\n{digest}{mint_refusal_correction}\n{refire_recovery}\n{unpublished}",
                    consult_terminal_label(
                        &snapshot.consult.consult_id,
                        terminal_phase,
                        notice_reason
                    )
                )
            }
        };
        let wake_text = system_reminder(&format!("{}{wake_text}", consult_review_prefix(&result)));
        let notify_scope = ports
            .store()
            .consult_notify_scope(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let mut payload = json!({
            "scope": notify_scope,
            "target_session_id": snapshot.consult.caller_session,
            "no_reply": false,
            "transport": transport,
            "target_is_subagent": target_is_subagent,
            "resolve_prompt_context": true,
            "path": output_path.as_ref().map(|path| path.to_string_lossy().into_owned()),
            "staged": staged_output.as_ref().ok().and_then(StagedConsultOutput::folder_name),
            "report_bytes": staged_output.as_ref().ok().and_then(StagedConsultOutput::report_bytes),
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
        let notify = TerminalNotifyIntent {
            effect_id: format!("notify-consult-{}", snapshot.consult.consult_id),
            target_session: snapshot.consult.caller_session.clone(),
            owner_provider: snapshot.consult.caller_provider_id.clone(),
            intent_epoch: 0,
            transport: Some(transport.to_string()),
            payload_json: payload.to_string(),
            next_reconcile_at: now,
            reconcile_deadline: now + FINALIZE_RECONCILE_DEADLINE_MS,
        };
        let outcome = if quiet {
            ports.store().terminalize_consult_silent(
                &snapshot.consult.consult_id,
                expected_phase,
                snapshot.consult.phase_epoch,
                terminal_phase,
                reason,
                now,
            )
        } else {
            ports.store().terminalize_consult_with_intents(
                &snapshot.consult.consult_id,
                expected_phase,
                snapshot.consult.phase_epoch,
                terminal_phase,
                reason,
                &notify,
                now,
            )
        }
        .map_err(ManagerOpError::store)?;
        if matches!(outcome, ConsultCasOutcome::Applied { .. }) {
            self.consult.evict_terminal(&snapshot.consult.consult_id);
            if let Ok(staged) = staged_output {
                self.note_report_publication(
                    ports.as_ref(),
                    &snapshot.consult.consult_id,
                    staged.publish(),
                );
            }
            self.reclaim_consult_evidence_worktree(&snapshot.consult)
                .await;
        }
        Ok(outcome)
    }

    /// Note the outcome of publishing a report whose notice is already stored. The
    /// recovery puts one in place that couldn't be published.
    pub(crate) fn note_report_publication(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
        published: Result<PathBuf, String>,
    ) {
        if published.is_err() {
            self.consult
                .owe_report(consult_id, ports.recovery_clock().now_ms());
        }
        log_consult_output_error(consult_id, published);
    }

    /// The result an ended consult reports, from its stored rows. The report of a
    /// consult that ended before its file was in place is built from it as well.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn terminal_consult_result(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        terminal_phase: ConsultPhase,
        reason: &str,
        shortfall: Option<Value>,
        routing_refused: bool,
        refire_recovery: &str,
    ) -> Result<Value, ManagerOpError> {
        let round_zero = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?
            .into_iter()
            .find(|round| round.round == 0);
        let frozen_shortfall = round_zero
            .as_ref()
            .and_then(|round| round.shortfall_json.as_deref())
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .or(shortfall);
        let selection_meta = round_zero
            .as_ref()
            .and_then(|round| round.selection_meta_json.as_deref())
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let panel_of_one = if snapshot.consult.role == ConsultRole::PartitionParent
            || snapshot.plan_view.is_none()
        {
            false
        } else {
            frozen_panel_of_one(snapshot, round_zero.as_ref())?
        };
        let panel_seating = panel_seating_from_snapshot_round(
            snapshot,
            round_zero.as_ref(),
            Some(snapshot.member_verdicts.as_slice()),
        );
        let mut result = if terminal_failure_reason(reason) {
            terminal_failure_result_json(snapshot, reason)
        } else if let Some(result) = &snapshot.synthesis_result {
            serde_json::from_str::<Value>(&result.result_json)
                .unwrap_or_else(|_| json!({ "body": result.result_json }))
        } else {
            match consult_result_json(snapshot, "", frozen_shortfall, selection_meta, panel_of_one)
            {
                Ok(result) => result,
                Err(error) if terminal_phase == ConsultPhase::Failed => json!({
                    "degraded": true,
                    "terminal_reason": reason,
                    "recovery_error": error.message,
                }),
                Err(error) => return Err(error),
            }
        };
        if !refire_recovery.is_empty() {
            if !result.is_object() {
                result = json!({"body": result});
            }
            result["specRefireRecovery"] = json!(refire_recovery);
        }
        if let (Some(object), Some(panel_seating)) = (result.as_object_mut(), panel_seating) {
            object
                .entry("header".to_string())
                .or_insert_with(|| json!({}))["panelSeating"] = json!(panel_seating);
        }
        let review_shortfall = if snapshot.consult.role == ConsultRole::PartitionParent {
            self.partition_parent_review_shortfall(ports, snapshot)?
        } else if routing_refused && snapshot.consult.fanout_started_at.is_none() {
            // Routing rejected the request before review began. Lead with its
            // refusal, not a shortfall for a review that did not start.
            None
        } else {
            consult_review_shortfall(snapshot, round_zero.as_ref(), reason)
        };
        // Recompute from verdict rows, including when replaying an older synthesis.
        if let Some(header) = result.get_mut("header").and_then(Value::as_object_mut) {
            header.remove("reviewShortfall");
        }
        if let Some(line) = review_shortfall {
            if !result.is_object() {
                result = json!({"body": result});
            }
            result["header"]["reviewShortfall"] = json!(line);
        }
        let spend_switches = ports
            .store()
            .consult_spend_switches(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        if !spend_switches.is_empty() {
            if !result.is_object() {
                result = json!({"body": result});
            }
            result["header"]["spendSwitches"] = json!(spend_switches);
        }
        if matches!(reason, "member_died" | "panel_exhausted") {
            let events = output_ceiling_execution_events(&snapshot.attempts);
            if !events.is_empty() {
                if !result.is_object() {
                    result = json!({"body": result});
                }
                result
                    .as_object_mut()
                    .unwrap()
                    .entry("header")
                    .or_insert_with(|| json!({}))["outputCeilingRecovery"] = json!(events);
            }
        }
        if let Some(reason) = ports
            .store()
            .campaign_route_disposition_reason(&snapshot.consult.consult_id)?
        {
            if !result.is_object() {
                result = json!({"body": result});
            }
            result["routeDisposition"] = json!({"route": "verdict", "reason": reason});
        }
        if snapshot.consult.kind == ConsultKind::Spec && terminal_phase == ConsultPhase::Done {
            let missing = self.spec_mint_missing_details(ports, snapshot)?;
            if !missing.nonblocking.is_empty() {
                if !result.is_object() {
                    result = json!({"body": result});
                }
                result["specLostDetailReport"] =
                    json!(render_spec_lost_detail_report(&missing.nonblocking));
            }
        }
        Ok(result)
    }

    /// Fails a spec consult through the spec cancel verb and, when that write
    /// applied, evicts the consult's per-consult drive state. Spec consults end
    /// here instead of in `terminalize_consult`, whose store write is
    /// verdict-only.
    pub async fn fail_spec_consult(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        expected_phase: CampaignPhase,
        reason: &str,
    ) -> Result<MutationOutcome, ManagerOpError> {
        let outcome = self
            .cancel_spec_and_publish_failure(ports, snapshot, expected_phase, reason)
            .await?;
        if matches!(outcome, MutationOutcome::Applied) {
            self.consult.evict_terminal(&snapshot.consult.consult_id);
            self.spec
                .evict_slice_fence_repair(&snapshot.consult.consult_id);
        }
        Ok(outcome)
    }

    /// Evicts the per-consult drive state of every tracked consult that has
    /// ended or no longer exists. Paths outside this module (a spec work graph
    /// completing, a supersession, a refused fire) end consults without
    /// calling `Consult::evict_terminal`, and nothing drives an ended consult
    /// again, so this sweep is what removes their entries. The maps hold only
    /// consults that recently failed, capped or waited on a child, so the
    /// sweep reads few rows.
    pub fn evict_ended_consult_drive_state(&self, ports: &dyn CampaignPorts) {
        self.spec.evict_ended_slice_fence_repairs(ports.store());
        for consult_id in self.consult.tracked_consult_ids() {
            match ports.store().get_consult(&consult_id) {
                Ok(Some(consult)) if !consult.phase.is_terminal() => {}
                Ok(_) => self.consult.evict_terminal(&consult_id),
                // An unreadable row keeps its entries until a later sweep reads it.
                Err(_) => {}
            }
        }
    }
}

pub(super) fn unknown_spending_sends(snapshot: &ConsultSnapshot) -> Vec<Value> {
    snapshot
        .attempts
        .iter()
        .filter_map(|attempt| {
            let sent = attempts::unknown_spending_send_time(attempt)?;
            let model =
                frozen_attempt_route_key(attempt).unwrap_or_else(|| attempt.subject_key.clone());
            Some(json!({"model": model, "sentAtMs": sent}))
        })
        .collect()
}

pub fn synthesis_sentinels(raw: Option<&str>) -> Vec<String> {
    let Some(value) = raw.and_then(|raw| serde_json::from_str::<Value>(raw).ok()) else {
        return Vec::new();
    };
    value
        .get("sentinels")
        .or_else(|| {
            value
                .get("header")
                .and_then(|header| header.get("sentinels"))
        })
        .and_then(Value::as_array)
        .map(|sentinels| {
            sentinels
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

pub fn render_consult_member_view(
    consult: &ConsultRecord,
    units: &[EvidenceUnit],
    previous_watermark: usize,
    root: &Path,
) -> prefrontal_core::evidence::render::MemberViewParts {
    let mut rendered = match evidence_provenance(consult) {
        Some(provenance) => render_member_view_parts_with_root_and_provenance(
            units,
            previous_watermark,
            Some(root),
            Some(provenance),
        ),
        None => render_member_view_parts_with_root(units, previous_watermark, Some(root)),
    };
    rendered
        .package
        .push_str(&mention_resolution_notes(consult));
    rendered.package =
        crate::spec::evidence_paths::package_warnings(&consult.prompt_json, units, root)
            + &rendered.package;
    rendered
}

pub fn synthesis_package_header(
    consult: &ConsultRecord,
    units: &[EvidenceUnit],
    root: &Path,
) -> String {
    let rendered = match evidence_provenance(consult) {
        Some(provenance) => render_package_header_with_root_and_provenance(units, root, provenance),
        None => render_package_header_with_root(units, root),
    };
    let header = [
        "## Evidence snapshot",
        "## What this package covers",
        "## Coverage manifest",
    ]
    .iter()
    .filter_map(|heading| markdown_section(&rendered, heading))
    .map(str::trim_end)
    .collect::<Vec<_>>()
    .join("\n\n");
    crate::spec::evidence_paths::package_warnings(&consult.prompt_json, units, root) + &header
}

pub fn mechanical_member_aliases(value: &Value) -> BTreeMap<String, String> {
    let mut members = Vec::new();
    let mut add = |member: Option<&str>| {
        if let Some(member) = member.filter(|member| !member.is_empty()) {
            if !members.iter().any(|existing| existing == member) {
                members.push(member.to_string());
            }
        }
    };
    if let Some(verdicts) = value.get("verdicts").and_then(Value::as_array) {
        for verdict in verdicts {
            add(verdict.get("member_id").and_then(Value::as_str));
        }
    }
    if let Some(matrix) = value.get("matrix").and_then(Value::as_object) {
        for key in [
            "stance_edges",
            "evidence_overlap",
            "citation_health",
            "unresolved_targets",
        ] {
            if let Some(rows) = matrix.get(key).and_then(Value::as_array) {
                for row in rows {
                    for member_key in [
                        "source_member_id",
                        "target_member_id",
                        "left_member_id",
                        "right_member_id",
                        "member_id",
                    ] {
                        add(row.get(member_key).and_then(Value::as_str));
                    }
                    if let Some(candidates) =
                        row.get("candidate_member_ids").and_then(Value::as_array)
                    {
                        for candidate in candidates {
                            add(candidate.as_str());
                        }
                    }
                }
            }
        }
    }
    members
        .into_iter()
        .enumerate()
        .map(|(index, member)| (member, format!("m{index}")))
        .collect()
}

/// Render only the decision-bearing parts of a synthesis assessment. The full
/// value remains frozen in the attempt context for validation; this text is a
/// deliberately smaller model-facing view because the model is not allowed to
/// rewrite the mechanical matrix or evidence package.
pub fn render_mechanical_assessment(value: &Value) -> String {
    let aliases = mechanical_member_aliases(value);
    let mut out = String::new();
    out.push_str("ALIASES\n");
    for (member, alias) in &aliases {
        let _ = writeln!(out, "{alias} = {member}");
    }

    out.push_str("\nHEADER\n");
    out.push_str(&pretty_json(value.get("header")));

    out.push_str("\n\nEVIDENCE OVERLAP (informative pairs only)\n");
    let mut overlaps = value
        .get("matrix")
        .and_then(|matrix| matrix.get("evidence_overlap"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let jaccard = row.get("jaccard")?.as_f64()?;
            (jaccard > 0.0 && jaccard.is_finite()).then_some((jaccard, row))
        })
        .collect::<Vec<_>>();
    overlaps.sort_by(|left, right| right.0.total_cmp(&left.0));
    let omitted = overlaps.len().saturating_sub(2_000);
    overlaps.truncate(2_000);
    for (jaccard, row) in overlaps {
        let left = row
            .get("left_claim_id")
            .and_then(Value::as_str)
            .map(|id| compact_claim_ref(id, &aliases))
            .unwrap_or_else(|| "?".to_string());
        let right = row
            .get("right_claim_id")
            .and_then(Value::as_str)
            .map(|id| compact_claim_ref(id, &aliases))
            .unwrap_or_else(|| "?".to_string());
        let _ = writeln!(out, "{left} x {right}: {jaccard:.4}");
    }
    if omitted > 0 {
        let _ = writeln!(out, "(+{omitted} more below 0.05)");
    }

    out.push_str("\nCITATION HEALTH\n");
    let mut unhealthy = false;
    if let Some(rows) = value
        .get("matrix")
        .and_then(|matrix| matrix.get("citation_health"))
        .and_then(Value::as_array)
    {
        for row in rows {
            let flags = [
                ("cites_nothing", "cites_nothing"),
                ("cites_rejected", "cites_rejected"),
                ("stale_basis", "stale_basis"),
                ("only_rejected_or_stale", "only_rejected_or_stale"),
            ]
            .iter()
            .filter_map(|(key, label)| {
                row.get(*key)
                    .and_then(Value::as_bool)
                    .filter(|set| *set)
                    .map(|_| *label)
            })
            .collect::<Vec<_>>();
            if !flags.is_empty() {
                unhealthy = true;
                let claim = row
                    .get("claim_id")
                    .and_then(Value::as_str)
                    .map(|id| compact_claim_ref(id, &aliases))
                    .unwrap_or_else(|| "?".to_string());
                let _ = writeln!(out, "{claim}: {}", flags.join(", "));
            }
        }
    }
    if !unhealthy {
        out.push_str("all claims cite live evidence.\n");
    }

    out.push_str("\nSTANCE EDGES\n");
    if let Some(rows) = value
        .get("matrix")
        .and_then(|matrix| matrix.get("stance_edges"))
        .and_then(Value::as_array)
    {
        for row in rows {
            let mut compact = row.clone();
            if let Some(object) = compact.as_object_mut() {
                for key in ["source_claim_id", "target_claim_id"] {
                    if let Some(reference) = object.get(key).and_then(Value::as_str) {
                        object.insert(
                            key.to_string(),
                            Value::String(compact_claim_ref(reference, &aliases)),
                        );
                    }
                }
                for key in ["source_member_id", "target_member_id"] {
                    if let Some(member) = object.get(key).and_then(Value::as_str) {
                        object.insert(
                            key.to_string(),
                            Value::String(compact_member_ref(member, &aliases)),
                        );
                    }
                }
            }
            let _ = writeln!(
                out,
                "{}",
                serde_json::to_string(&compact).unwrap_or_else(|_| compact.to_string())
            );
        }
    }

    out.push_str("\nUNRESOLVED TARGETS\n");
    if let Some(rows) = value
        .get("matrix")
        .and_then(|matrix| matrix.get("unresolved_targets"))
        .and_then(Value::as_array)
    {
        for row in rows {
            let mut compact = row.clone();
            if let Some(object) = compact.as_object_mut() {
                for key in ["source_claim_id", "target_claim_id"] {
                    if let Some(reference) = object.get(key).and_then(Value::as_str) {
                        object.insert(
                            key.to_string(),
                            Value::String(compact_claim_ref(reference, &aliases)),
                        );
                    }
                }
                if let Some(candidates) =
                    object.get("candidate_member_ids").and_then(Value::as_array)
                {
                    let compact_candidates = candidates
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|member| Value::String(compact_member_ref(member, &aliases)))
                        .collect::<Vec<_>>();
                    object.insert(
                        "candidate_member_ids".to_string(),
                        Value::Array(compact_candidates),
                    );
                }
            }
            let _ = writeln!(
                out,
                "{}",
                serde_json::to_string(&compact).unwrap_or_else(|_| compact.to_string())
            );
        }
    }

    out.push_str("\nBLIND SEATS\n");
    out.push_str(
        "Seats listed here could not see what they asked for. Name each one and what it lacked in the verdict; their positions are not agreement and are excluded from the disagreement ratio.\n",
    );
    out.push_str(&pretty_json(
        value
            .get("header")
            .and_then(|header| header.get("blindSeats")),
    ));
    out.push_str("\n\nSENTINELS\n");
    out.push_str(&pretty_json(value.get("sentinels")));
    out.push_str("\n\nDISAGREEMENT RATIO\n");
    out.push_str(&pretty_json(value.get("disagreement_ratio")));
    out.push_str("\n\nVERDICT REFS\n");
    out.push_str(&pretty_json(value.get("verdict_refs")));
    out.push_str("\n\nVERDICTS\n");
    if value["verdicts"].as_array().is_some_and(|verdicts| {
        verdicts
            .iter()
            .any(|verdict| verdict["verdict_status"] == "partial")
    }) {
        out.push_str("Some verdicts are partial: their seat stopped before it submitted, so they hold only the claims it recorded. Weigh each recorded claim on its evidence like any other. A partial seat's silence on a point is neither agreement nor disagreement, and a partial verdict is not a full vote.\n");
    }
    out.push_str(&pretty_json(value.get("verdicts")));
    out
}

/// Map each fanout attempt id listed under `verdict_refs` to the member id whose
/// verdict it produced. The attempt id carries `-r<round>-slot<n>-` and every
/// verdict carries `round` plus a `slot<n>:` member prefix, so the join is
/// mechanical and needs no positional assumption between the two arrays.
pub fn verdict_ref_member_aliases(frozen: &Value) -> BTreeMap<String, String> {
    let verdicts = frozen
        .get("verdicts")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    frozen
        .get("verdict_refs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter_map(|attempt_id| {
            let (_, tail) = attempt_id.split_once("-r")?;
            let (round, rest) = tail.split_once("-slot")?;
            let slot: String = rest.chars().take_while(char::is_ascii_digit).collect();
            if round.is_empty() || slot.is_empty() {
                return None;
            }
            let member = verdicts.iter().find_map(|verdict| {
                let verdict_round = verdict.get("round")?;
                let same_round =
                    verdict_round
                        .as_str()
                        .map(|value| value == round)
                        .or_else(|| {
                            verdict_round
                                .as_i64()
                                .map(|value| value.to_string() == round)
                        })?;
                let member_id = verdict.get("member_id")?.as_str()?;
                (same_round && member_id.starts_with(&format!("slot{slot}:")))
                    .then(|| member_id.to_string())
            })?;
            Some((attempt_id.to_string(), member))
        })
        .collect()
}

pub fn merge_aggregator_narrative(frozen: &Value, narrative: &Value) -> Result<Value, String> {
    let object = narrative
        .as_object()
        .ok_or_else(|| "aggregator output is not an object".to_string())?;
    if object
        .keys()
        .any(|key| key != "narrative" && key != "recommendation")
        || object
            .get("narrative")
            .and_then(Value::as_str)
            .is_none_or(|value| value.trim().is_empty())
    {
        return Err("aggregator may write only narrative and recommendation".to_string());
    }
    let recommendation_ids = object
        .get("recommendation")
        .and_then(Value::as_array)
        .ok_or_else(|| "aggregator recommendation must be an array of claim IDs".to_string())?;
    let aliases = mechanical_member_aliases(frozen);
    let verdict_ref_members = verdict_ref_member_aliases(frozen);
    let claims = frozen
        .get("verdicts")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|verdict| {
            let member_id = verdict.get("member_id")?.as_str()?;
            Some(
                verdict
                    .get("claims")?
                    .as_array()?
                    .iter()
                    .filter_map(move |claim| {
                        let claim_id = claim.get("id")?.as_str()?;
                        let statement = claim.get("statement")?.as_str()?;
                        Some((format!("{member_id}::{claim_id}"), statement.to_string()))
                    }),
            )
        })
        .flatten()
        .collect::<BTreeMap<_, _>>();
    let recommendation = recommendation_ids
        .iter()
        .map(|claim_id| {
            let submitted_id = claim_id
                .as_str()
                .ok_or_else(|| "aggregator recommendation IDs must be strings".to_string())?;
            let claim_id = claims
                .contains_key(submitted_id)
                .then_some(submitted_id.to_string())
                .or_else(|| {
                    // Dotted forms the model may write for the same claim: `m0.c1` (the
                    // compact alias the prompt offers), `<fanout attempt id>.c1` (the
                    // VERDICT REFS ids the prompt lists beside the verdicts; a live opus-5
                    // synthesizer read those as the namespace) and `<member id>.c1` (the
                    // member id with a dot in place of `::`). Member ids themselves carry
                    // dots (`gemini-3.8-flash`), so both the first and the last dot are
                    // tried as the boundary; every candidate still has to name a stored
                    // claim, so a wrong split cannot invent one.
                    let splits = [submitted_id.split_once('.'), submitted_id.rsplit_once('.')];
                    splits.into_iter().flatten().find_map(|(alias, claim)| {
                        aliases
                            .iter()
                            .find_map(|(member, mapped_alias)| {
                                (mapped_alias == alias).then(|| format!("{member}::{claim}"))
                            })
                            .or_else(|| {
                                verdict_ref_members
                                    .get(alias)
                                    .map(|member| format!("{member}::{claim}"))
                            })
                            .or_else(|| {
                                let direct = format!("{alias}::{claim}");
                                claims.contains_key(&direct).then_some(direct)
                            })
                            .filter(|candidate| claims.contains_key(candidate))
                    })
                })
                .ok_or_else(|| {
                    format!("aggregator recommendation references unknown claim {submitted_id}")
                })?;
            let statement = claims.get(&claim_id).ok_or_else(|| {
                format!("aggregator recommendation references unknown claim {submitted_id}")
            })?;
            Ok(json!({ "claim_id": claim_id, "statement": statement }))
        })
        .collect::<Result<Vec<_>, String>>()?;

    let mut result = frozen.clone();
    let result_object = result
        .as_object_mut()
        .ok_or_else(|| "frozen synthesis payload is not an object".to_string())?;
    result_object.insert("narrative".into(), object["narrative"].clone());
    result_object.insert("narrative_authority".into(), json!("non_authoritative"));
    result_object.insert("recommendation".into(), Value::Array(recommendation));
    Ok(result)
}

/// Spec-member sends still use this cache namespace; remove it once those
/// sends use the role-material caching path.
pub const MEMBER_CONSULT_CACHE_KEY_V3: &str = "alfonso-member-v3";

/// The whole Athena member prompt for the current state. The round instruction is
/// the last block so a later round can append to this prompt without editing it.
pub fn member_consult_prompt(
    prompt_json: &str,
    panel_context: Option<&str>,
    package: &str,
    correction_digest: &str,
    round: i64,
    forced_final: bool,
) -> String {
    caller_context_prompt(
        panel_context,
        crate::consult::seat_prompt::athena_full_prompt(
            &consult_request_prose(prompt_json),
            package,
            correction_digest,
            round,
            forced_final,
        ),
    )
}

pub const CONSULT_CANCEL_GRACE_MS: i64 = 60_000;

pub fn consult_result_json(
    snapshot: &ConsultSnapshot,
    verdict_json: &str,
    shortfall: Option<Value>,
    selection_meta: Option<Value>,
    panel_of_one: bool,
) -> Result<Value, ManagerOpError> {
    let requested = requested_plan(snapshot)?;
    let executed = executed_plan(snapshot)?;
    let plan_view = snapshot
        .plan_view
        .as_ref()
        .ok_or_else(|| ManagerOpError::corrupt("consult has no typed plan view"))?;
    let evidence = if !executed.gather {
        "skipped-by-plan"
    } else if snapshot.consult.gatherer_failed {
        "degraded(gatherer_failed)"
    } else {
        "performed"
    };
    let verdict = serde_json::from_str::<Value>(verdict_json)
        .unwrap_or_else(|_| Value::String(verdict_json.to_string()));
    Ok(json!({
        "header": {
            "requestedPlan": requested,
            "executedPlan": executed,
            "clamps": plan_view.clamps(),
            "panel_of_1": panel_of_one,
            // Only a policy panel wider than one promises cross-member
            // corroboration, and this header is written only when no synthesis
            // compared the members, so such a panel is flagged. A panel of one
            // never promised a second reader and is not flagged.
            "not_corroborated": !panel_of_one,
            "evidence": evidence,
            "classifier_default_applied": plan_view.classifier_default_applied(),
            "shortfall": shortfall,
            "selectionMeta": selection_meta,
            "token_usage": token_usage_rollup(&snapshot.attempts),
        },
        "verdict": verdict,
    }))
}

pub fn consult_terminal_label(
    consult_id: &str,
    terminal_phase: ConsultPhase,
    reason: &str,
) -> String {
    // Dirty-path refusals are bounded by path count, not character count: clipping the generic
    // failure detail here can hide the end of a path and make the caller's include fix unusable.
    let rendered_reason = if reason.starts_with("dirty_repository:") {
        reason.to_string()
    } else {
        render_failure_detail(reason)
    };
    format!(
        "Athena consult {consult_id} ended in phase {} ({rendered_reason})",
        terminal_phase.token()
    )
}

pub fn panel_notice_reset(reset: Option<i64>, now: i64) -> String {
    let Some((reset, time)) = reset.filter(|reset| *reset > 0).and_then(|reset| {
        chrono::DateTime::<chrono::Utc>::from_timestamp_millis(reset).map(|time| (reset, time))
    }) else {
        return "unknown".to_string();
    };
    let seconds = reset.saturating_sub(now).unsigned_abs().div_ceil(1000);
    let duration = if seconds >= 86_400 {
        format!("{}d {}h", seconds / 86_400, seconds % 86_400 / 3600)
    } else if seconds >= 3600 {
        format!("{}h {}m", seconds / 3600, seconds % 3600 / 60)
    } else if seconds >= 60 {
        format!("{}m {}s", seconds / 60, seconds % 60)
    } else {
        format!("{seconds}s")
    };
    let relative = if reset > now {
        format!("in {duration}")
    } else {
        format!("{duration} ago")
    };
    format!("{} ({relative})", time.format("%Y-%m-%d %H:%M:%S UTC"))
}

pub fn panel_notice_is_wall(reason: &str) -> bool {
    matches!(
        reason,
        "quota_exhausted"
            | "account_pool_exhausted"
            | "account_hold"
            | "credential_unentitled"
            | "credential_billing_exhausted"
            | "subscription_reserve"
            | "cooldown"
            | "cooldown_active"
            | "backoff_active"
            | "unavailable"
            | "not_available"
    )
}

/// Build the wake from structured refusals, not the terminal reason's full routing
/// rejection list. Keep the stored reason and output artifacts unchanged for audits.
pub fn consult_panel_refusal_notice(
    result: &Value,
    reason: &str,
    now: i64,
) -> Option<(String, String)> {
    let panels = if reason == "panel_unavailable" {
        vec![(
            "Panel".to_string(),
            &result["header"]["panelSeating"],
            &result["header"]["shortfall"],
        )]
    } else if reason.starts_with("all_partitions_failed:")
        || reason.starts_with("partition_material_below_minimum:")
    {
        result["partitions"]
            .as_array()?
            .iter()
            .filter(|partition| partition["terminalReason"] == "panel_unavailable")
            .map(|partition| {
                (
                    format!("Partition {} panel", partition["partitionId"]),
                    &partition["panelRefusal"],
                    &partition["panelRefusal"]["shortfall"],
                )
            })
            .collect::<Vec<_>>()
    } else {
        return None;
    };
    if panels.is_empty() {
        return None;
    }
    // The partition rollup's first clause contains the outcome and breadth. Its
    // later clauses repeat the per-model rejection arrays from each child.
    let reason = reason.split(';').next().unwrap_or(reason).to_string();
    let mut lines = vec![format!("Failure: {reason}")];
    let mut earliest = None::<i64>;
    let mut reset_expected = false;
    let mut walls = Vec::new();
    let mut seen_walls = BTreeSet::new();
    let mut counts = BTreeMap::<String, u64>::new();
    for (index, (label, seating, shortfall)) in panels.iter().enumerate() {
        // Family diversity and package fit cannot improve at a quota reset.
        // Other shortfalls keep the existing reset diagnostic, even if unknown.
        reset_expected |= !matches!(
            shortfall["code"].as_str(),
            Some("diversity_unmeetable" | "package_unmeetable")
        );
        if index < 8 {
            let count = |field: &str| {
                seating[field]
                    .as_u64()
                    .map(|count| count.to_string())
                    .unwrap_or_else(|| "unknown".to_string())
            };
            lines.push(format!(
                "{label}: {}/{} seats filled",
                count("seated"),
                count("requested")
            ));
        }
        let reset = seating["earliestResetAtMs"]
            .as_i64()
            .or_else(|| shortfall["earliestResetAtMs"].as_i64())
            .or_else(|| earliest_panel_reset(Some(shortfall)));
        if let Some(reset) = reset.filter(|reset| *reset > 0) {
            earliest = Some(earliest.map_or(reset, |known| known.min(reset)));
        }
        for cause in shortfall["causes"].as_array().into_iter().flatten() {
            if let Some(histogram) = cause["reasons"].as_object() {
                // Routing's summary row counts omitted rows only; explicit rows
                // still contribute their own reasons once per panel selection.
                for (reason, count) in histogram {
                    if let Some(count) = count.as_u64() {
                        *counts.entry(reason.clone()).or_default() += count;
                    }
                }
                continue;
            }
            let reason = cause["reason"].as_str().unwrap_or("unknown");
            let reset = prefrontal_base::routing_wait::panel_cause_reset_ms(cause);
            if panel_notice_is_wall(reason) {
                if let Some(model) = cause["model"].as_str() {
                    if seen_walls.insert((model, reason, reset)) {
                        // Panel shortfalls can collapse credential fences into
                        // unavailable. Name them, but show specific walls first.
                        let generic =
                            matches!(reason, "unavailable" | "not_available") && reset.is_none();
                        walls.push((
                            generic,
                            format!(
                                "{}: {} (reset {})",
                                truncate_utf8_bytes(model, 96),
                                truncate_utf8_bytes(reason, 64),
                                panel_notice_reset(reset, now)
                            ),
                        ));
                    }
                }
            } else {
                *counts.entry(reason.to_string()).or_default() += 1;
            }
        }
    }
    if panels.len() > 8 {
        lines.push(format!("+{} more panels", panels.len() - 8));
    }
    if earliest.is_some() || reset_expected {
        // Routing reports when it next checks a walled account, at most 15 minutes ahead,
        // not when the provider's limit resets. A relaunch at that time can be refused again.
        lines.push(format!(
            "Routing checks walled models again: {} (they may still be walled then)",
            panel_notice_reset(earliest, now)
        ));
    }
    if !walls.is_empty() {
        walls.sort_by_key(|(generic, _)| *generic);
        lines.push(format!(
            "Walled models:\n{}",
            walls
                .iter()
                .take(8)
                .map(|(_, wall)| format!("- {wall}"))
                .collect::<Vec<_>>()
                .join("\n")
        ));
        if walls.len() > 8 {
            lines.push(format!("+{} more", walls.len() - 8));
        }
    }
    if !counts.is_empty() {
        lines.push(format!(
            "Other rejections (across {} panel selections): {}",
            panels.len(),
            counts
                .iter()
                .map(|(reason, count)| format!("{reason}={count}"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    lines.push("Verdict: none banked".to_string());
    Some((reason, lines.join("\n")))
}

/// Short caller-facing digest for the consult completion wake. The full result
/// header is diagnostics (the consult detail and output file carry it); dumping it
/// into the caller's context buries the two facts the caller acts on: whether
/// a verdict exists and whether the run degraded: under kilobytes of routing
/// metadata.
pub fn consult_notify_digest(result: &Value) -> String {
    if result["label"] == "partition_parent" {
        return partition_parent_report_header(result);
    }
    let header = &result["header"];
    let panel_seating = &header["panelSeating"];
    let seating_text = panel_seating["shortfallText"]
        .as_str()
        .or_else(|| panel_seating["summary"].as_str());
    let seating_unknown = ["requested", "seated"]
        .iter()
        .any(|field| panel_seating.get(*field).is_some_and(Value::is_null));
    if let Some(failure) = result.get("failure").filter(|failure| failure.is_object()) {
        let code = failure["code"].as_str().unwrap_or("operational_failure");
        let provider_error = failure["provider_error"]
            .get("code")
            .and_then(Value::as_str)
            .map(|provider_code| format!(": {provider_code}"))
            .unwrap_or_default();
        let provider_message =
            prefrontal_base::llm_runner_consumer::provider_message::provider_message_from_error(
                &failure["provider_error"],
            )
            .map(|message| format!(" ({message})"))
            .unwrap_or_default();
        let refire = failure
            .get("how_to_refire")
            .and_then(Value::as_str)
            .filter(|instruction| !instruction.trim().is_empty())
            .map(|instruction| format!("\nAction: {instruction}"))
            .unwrap_or_default();
        // When returning a terminal failure, include the deterministic draft-repair
        // instruction in the immediate response because this is often the only failure
        // text the caller sees; otherwise another read is needed before recovery is clear.
        let panel_line = if seating_unknown {
            seating_text
                .map(|text| format!("\nPanel: {text}"))
                .unwrap_or_default()
        } else {
            String::new()
        };
        return format!(
            "Failure: {code}{provider_error}{provider_message}{panel_line}\nVerdict: none banked{refire}"
        );
    }
    let mut lines = Vec::new();
    let seated = header["selectionMeta"]["seatedVariants"]
        .as_array()
        .map(|slots| {
            slots
                .iter()
                .filter_map(|slot| slot["routeKey"].as_str())
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default();
    if let Some(text) = seating_text {
        lines.push(format!("Panel: {text}"));
    } else if !seated.is_empty() {
        lines.push(format!("Panel: {seated}"));
    }
    let mut flags: Vec<String> = Vec::new();
    if header["evidence"]
        .as_str()
        .is_some_and(|evidence| evidence.starts_with("degraded"))
    {
        flags.push("gatherer failed (evidence degraded)".to_string());
    }
    if header["classifier_default_applied"] == json!(true) {
        flags.push("classifier defaulted".to_string());
    }
    if header["panelSeating"]["shortfallText"].as_str().is_none() {
        if let Some(code) = header["panelSeating"]["shortfallCode"]
            .as_str()
            .or_else(|| header["shortfall"]["code"].as_str())
            .filter(|code| !code.is_empty())
        {
            flags.push(format!("panel shortfall: {code}"));
        }
    }
    if header["forced_final"] == json!(true) {
        flags.push("final round forced".to_string());
    }
    let blind = header["blindSeats"]
        .as_array()
        .map(|seats| {
            seats
                .iter()
                .filter_map(|seat| seat["member"].as_str())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if !blind.is_empty() {
        flags.push(format!(
            "blind seats (could not see what they asked for; not counted): {}",
            blind.join(", ")
        ));
    }
    if !flags.is_empty() {
        lines.push(format!("Flags: {}", flags.join("; ")));
    }
    // The verdict line derives from the synthesis result actually written. A
    // banked synthesis (the aggregator path) merges narrative + recommendation
    // into the result and has no top-level "verdict" key, so checking only
    // result["verdict"] printed "none banked" on every successful consult. The
    // non-synthesis path (consult_result_json) sets result["verdict"]; the
    // panel-of-1 passthrough sets result["narrative"]; the aggregator path sets
    // result["recommendation"]. A result is "banked" when any of those outcome
    // fields is present and non-empty.
    let verdict_present = match &result["verdict"] {
        Value::String(text) => !text.trim().is_empty(),
        Value::Null => false,
        _ => true,
    } || result.get("recommendation").is_some_and(|recommendation| {
        recommendation
            .as_array()
            .is_some_and(|entries| !entries.is_empty())
    }) || result.get("narrative").is_some_and(|narrative| {
        narrative
            .as_str()
            .is_some_and(|text| !text.trim().is_empty())
    });
    lines.push(if verdict_present {
        "Verdict: present (read the output file)".to_string()
    } else {
        "Verdict: none banked".to_string()
    });
    lines.join("\n")
}

/// Largest prose block a consult wake carries when the output file could not
/// be written.
pub const UNPUBLISHED_RESULT_MAX_BYTES: usize = 12_000;

/// The part of a consult wake that stands in for the output file when that
/// file could not be written. It names what is missing, then gives the fields
/// a head acts on as plain lines: for a failure, what failed and what to fix;
/// for a degraded terminal, the recovery error; for a verdict, the synthesis,
/// recommendation and member verdicts as the output file would have shown
/// them. The diagnostics appendix (matrix, references, attempts) is never
/// inlined: it is machine bookkeeping, and a wake is read by an agent.
pub fn render_unpublished_consult_result(result: &Value, write_error: Option<&str>) -> String {
    let mut lines = vec![match write_error.filter(|error| !error.trim().is_empty()) {
        Some(error) => format!(
            "The output file could not be written ({}), so this wake is the only copy of the result.",
            render_failure_detail(error)
        ),
        None => "The output file could not be written, so this wake is the only copy of the result."
            .to_string(),
    }];
    let field = |value: &Value, key: &str| {
        value
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(str::to_string)
    };
    if let Some(failure) = result.get("failure").filter(|failure| failure.is_object()) {
        if let Some(what_failed) = field(failure, "what_failed") {
            lines.push(format!("What failed: {what_failed}"));
        }
        if let Some(what_to_fix) = field(failure, "what_to_fix") {
            lines.push(format!("What to fix: {what_to_fix}"));
        }
    }
    if result.get("degraded") == Some(&json!(true)) {
        lines.push("The result is a degraded recovery record, not a verdict.".to_string());
        if let Some(error) = field(result, "recovery_error") {
            lines.push(format!("Recovery error: {}", render_failure_detail(&error)));
        }
    }
    let has_prose = result.get("verdicts").is_some_and(Value::is_array)
        || result.get("narrative").is_some()
        || result.get("recommendation").is_some();
    if has_prose {
        let (markdown, _) = render_consult_markdown(result);
        let markdown = markdown.trim();
        if !markdown.is_empty() {
            let shown = truncate_utf8_bytes(markdown, UNPUBLISHED_RESULT_MAX_BYTES);
            lines.push(String::new());
            lines.push(shown.to_string());
            if shown.len() < markdown.len() {
                lines.push(format!(
                    "[cut at {UNPUBLISHED_RESULT_MAX_BYTES} bytes of {}; the rest was not kept]",
                    markdown.len()
                ));
            }
            lines.push(String::new());
        }
    } else if result.get("failure").is_none() && result.get("degraded").is_none() {
        let keys = result
            .as_object()
            .map(|object| object.keys().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        if !keys.is_empty() {
            lines.push(format!(
                "The result had no verdict or failure report; its fields were: {}.",
                keys.join(", ")
            ));
        }
    }
    lines.push(
        "Not kept anywhere: the diagnostics appendix (panel matrix, evidence references, attempt records). athena(action=\"show\") shows the consult's recorded progress."
            .to_string(),
    );
    lines.join("\n")
}

/// Where a consult's terminal report is published, without the warning
/// `consult_output_directory` logs for a missing caller directory: readers ask
/// often, and only the writer needs to report the fallback. A report is in
/// private storage, too, if its folder couldn't be confirmed when it was written.
pub fn published_consult_output_path(caller_directory: &str, consult_id: &str) -> PathBuf {
    let name = format!("consult-{consult_id}.md");
    let caller = prefrontal_core::stored_path::resolve_stored_path(caller_directory);
    let report = caller
        .join(".cortexkit/prefrontal/task-outputs")
        .join(&name);
    let private = default_task_output_directory().join(name);
    if !caller.is_dir() || (!report.is_file() && private.is_file()) {
        private
    } else {
        report
    }
}

pub fn consult_output_directory(caller_directory: &str, consult_id: &str) -> PathBuf {
    let caller = prefrontal_core::stored_path::resolve_stored_path(caller_directory);
    if caller.is_dir() {
        return caller.join(".cortexkit/prefrontal/task-outputs");
    }
    let fallback = default_task_output_directory();
    eprintln!(
        "[alfonso-core] WARN: caller directory absent for consult {consult_id}: {}; using daemon task-output fallback {}",
        caller.display(),
        fallback.display()
    );
    fallback
}

const TASK_OUTPUT_DATA_HOME_RULE: prefrontal_base::data_home::Rule =
    prefrontal_base::data_home::Rule {
        utf8_only: true,
        allow_empty_home: true,
    };

pub fn default_task_output_directory() -> PathBuf {
    if let Some(root) = prefrontal_base::test_paths::scratch_path("task-outputs") {
        return root;
    }
    task_output_directory_under(prefrontal_base::data_home::resolve(
        TASK_OUTPUT_DATA_HOME_RULE,
    ))
}

fn task_output_directory_under(data_home: Option<PathBuf>) -> PathBuf {
    data_home
        .unwrap_or_else(|| PathBuf::from("."))
        .join("cortexkit")
        .join("alfonso")
        .join("task-outputs")
}

#[cfg(test)]
mod task_output_path_tests {
    use super::{task_output_directory_under, TASK_OUTPUT_DATA_HOME_RULE};

    // Non-UTF-8 environment values and their byte-for-byte paths are Unix cases.
    #[cfg(unix)]
    #[test]
    fn unix_task_output_path_goldens() {
        use prefrontal_base::data_home::resolve_unix;
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        type Golden = (
            &'static str,
            Option<&'static [u8]>,
            Option<&'static [u8]>,
            &'static [u8],
        );
        let cases: [Golden; 6] = [
            (
                "nonempty XDG",
                Some(b"/data"),
                Some(b"/home/example"),
                b"/data/cortexkit/alfonso/task-outputs",
            ),
            (
                "unset XDG",
                None,
                Some(b"/home/example"),
                b"/home/example/.local/share/cortexkit/alfonso/task-outputs",
            ),
            (
                "empty XDG",
                Some(b""),
                Some(b"/home/example"),
                b"/home/example/.local/share/cortexkit/alfonso/task-outputs",
            ),
            (
                "both unset",
                None,
                None,
                b"./cortexkit/alfonso/task-outputs",
            ),
            (
                "empty HOME",
                None,
                Some(b""),
                b".local/share/cortexkit/alfonso/task-outputs",
            ),
            (
                "both non-UTF-8",
                Some(b"/data\xff"),
                Some(b"/home\xff"),
                b"./cortexkit/alfonso/task-outputs",
            ),
        ];
        for (case, xdg, home, expected) in cases {
            let data_home = resolve_unix(
                xdg.map(OsStr::from_bytes),
                home.map(OsStr::from_bytes),
                TASK_OUTPUT_DATA_HOME_RULE,
            );
            let actual = task_output_directory_under(data_home);
            assert_eq!(actual.as_os_str().as_bytes(), expected, "{case}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_task_output_path_uses_platform_data_home() {
        let data_home = prefrontal_base::data_home::resolve(TASK_OUTPUT_DATA_HOME_RULE)
            .expect("Windows platform data home");
        let expected = data_home.join(r"cortexkit\alfonso\task-outputs");
        assert_eq!(task_output_directory_under(Some(data_home)), expected);
    }
}

/// Write `body` to `name` in a report directory and return its path. The file
/// is rewritten only when its bytes differ, through a renamed sibling so a
/// concurrent reader never sees half of it.
pub fn write_report_file(directory: &Path, name: &str, body: &str) -> Result<PathBuf, String> {
    let path = directory.join(name);
    if std::fs::read(&path).is_ok_and(|existing| existing == body.as_bytes()) {
        return Ok(path);
    }
    std::fs::create_dir_all(directory)
        .map_err(|error| format!("create {}: {error}", directory.display()))?;
    let staging = directory.join(format!(".{name}.{}.tmp", std::process::id()));
    prefrontal_base::tracked_io::write(
        prefrontal_core::write_ledger::Domain::Artifacts,
        "",
        &staging,
        body.as_bytes(),
    )
    .map_err(|error| format!("write {}: {error}", staging.display()))?;
    std::fs::rename(&staging, &path).map_err(|error| {
        let _ = std::fs::remove_file(&staging);
        format!("rename into {}: {error}", path.display())
    })?;
    Ok(path)
}

pub struct StagedConsultOutput {
    directory: PathBuf,
    output_path: PathBuf,
}

impl Drop for StagedConsultOutput {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

impl StagedConsultOutput {
    /// Create an empty private folder in `output_directory`, beside the place of
    /// the consult's report.
    pub(crate) fn create(output_directory: &Path, consult: &ConsultRecord) -> Result<Self, String> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_OUTPUT: AtomicU64 = AtomicU64::new(0);

        std::fs::create_dir_all(output_directory)
            .map_err(|error| format!("create consult output directory: {error}"))?;
        let directory = loop {
            let nonce = NEXT_OUTPUT.fetch_add(1, Ordering::Relaxed);
            let directory = output_directory.join(format!(
                ".consult-{}.{}.{nonce}.tmp",
                consult.consult_id,
                std::process::id()
            ));
            match std::fs::create_dir(&directory) {
                Ok(()) => break directory,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(format!("create consult staging directory: {error}")),
            }
        };
        Ok(Self {
            directory,
            output_path: output_directory.join(format!("consult-{}.md", consult.consult_id)),
        })
    }

    /// The path the report has once it is published.
    pub(crate) fn output_path(&self) -> &Path {
        &self.output_path
    }

    /// Where the finished report waits until then.
    pub(crate) fn staged_path(&self) -> PathBuf {
        self.directory.join(
            self.output_path
                .file_name()
                .expect("consult output filename"),
        )
    }

    /// The staged report that a stored notice names, if it is still there.
    /// `folder` comes from the store, so it must be a plain staging name.
    pub(super) fn left_behind(output_path: &Path, consult_id: &str, folder: &str) -> Option<Self> {
        let plain = Path::new(folder).file_name() == Some(folder.as_ref())
            && folder.starts_with(&format!(".consult-{consult_id}."));
        let directory = output_path.parent()?.join(folder);
        (plain && directory.join(output_path.file_name()?).is_file()).then(|| Self {
            directory,
            output_path: output_path.to_path_buf(),
        })
    }

    /// The length of the finished report.
    pub(crate) fn report_bytes(&self) -> Option<u64> {
        std::fs::metadata(self.staged_path())
            .ok()
            .map(|file| file.len())
    }

    fn folder_name(&self) -> Option<String> {
        self.directory
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
    }

    pub(crate) fn publish(self) -> Result<PathBuf, String> {
        let diagnostics_name = self
            .output_path
            .with_extension("diagnostics.json")
            .file_name()
            .expect("consult diagnostics filename")
            .to_owned();
        let diagnostics = self.directory.join(&diagnostics_name);
        // Publish the appendix before the report that links to it.
        if diagnostics.exists() {
            std::fs::rename(
                &diagnostics,
                self.output_path.with_file_name(diagnostics_name),
            )
            .map_err(|error| format!("publish consult diagnostics: {error}"))?;
        }
        // Without this, losing power right after the rename can leave an empty or
        // half report under its final name, and recovery keeps a file that isn't empty.
        let staged = self.staged_path();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&staged)
            .and_then(|file| file.sync_all())
            .map_err(|error| format!("sync {}: {error}", staged.display()))?;
        std::fs::rename(&staged, &self.output_path).map_err(|error| {
            format!(
                "publish consult output {}: {error}",
                self.output_path.display()
            )
        })?;
        Ok(self.output_path.clone())
    }
}

pub fn stage_consult_output(
    output_directory: &Path,
    consult: &ConsultRecord,
    result: &Value,
    terminal_phase: ConsultPhase,
    reason: &str,
) -> Result<StagedConsultOutput, String> {
    let staged = StagedConsultOutput::create(output_directory, consult)?;
    write_consult_output_in(&staged.directory, consult, result, terminal_phase, reason)?;
    Ok(staged)
}

pub fn log_consult_output_error(consult_id: &str, output: Result<PathBuf, String>) {
    if let Err(error) = output {
        tracing::warn!(name: "consult_artifact_write_failed", consult_id, %error,
            "consult artifact could not be published");
    }
}

pub fn write_consult_output(
    consult: &prefrontal_core::consult::ConsultRecord,
    result: &Value,
    terminal_phase: ConsultPhase,
    reason: &str,
) -> Result<PathBuf, String> {
    let directory = consult_output_directory(&consult.caller_directory, &consult.consult_id);
    write_consult_output_in(&directory, consult, result, terminal_phase, reason)
}

pub fn write_consult_output_in(
    directory: &Path,
    consult: &ConsultRecord,
    result: &Value,
    terminal_phase: ConsultPhase,
    reason: &str,
) -> Result<PathBuf, String> {
    std::fs::create_dir_all(&directory)
        .map_err(|error| format!("create consult output directory: {error}"))?;
    let path = directory.join(format!("consult-{}.md", consult.consult_id));
    // The mechanical appendix (matrix, refs, attempt bookkeeping) dwarfs the
    // prose, and agents are told to READ this file, so it goes to a sibling
    // .diagnostics.json instead of the markdown body.
    let diagnostics_path =
        directory.join(format!("consult-{}.diagnostics.json", consult.consult_id));
    let rendered_result = render_failure_value(result);
    let (markdown, diagnostics) = render_consult_markdown(&rendered_result);
    // A skipped record (an image over the limits, a binary, a symlink) froze no
    // bytes, so it is not an included file. Its mention carries the skip reason.
    let includes = parse_evidence_includes(consult)
        .map_err(|error| error.message)?
        .into_iter()
        .filter(EvidenceIncludeRecord::is_frozen)
        .collect::<Vec<_>>();
    let evidence_ref = consult.evidence_ref.as_deref().unwrap_or("HEAD");
    let evidence_sha = consult
        .evidence_head_sha
        .as_deref()
        .map(|sha| sha.chars().take(8).collect::<String>())
        .unwrap_or_else(|| "unavailable".to_string());
    // File identity refers to all frozen source bytes; ranged entries also name
    // the excerpt digest and size that the panel actually received.
    let include_lines = includes
        .iter()
        .map(|include| {
            let placed_bytes = include.placed_bytes.unwrap_or(include.bytes).min(include.bytes);
            if let Some(selection) = include.selection.as_ref().filter(|selection| selection.excerpt) {
                let ranges = selection.ranges.iter().map(|(start, end)| format!("{start}-{end}")).collect::<Vec<_>>().join(", ");
                let file_sha256 = include.file_sha256.as_deref().unwrap_or(&include.sha256);
                let file_bytes = include.file_bytes.unwrap_or(include.bytes);
                let placement = if placed_bytes == include.bytes {
                    format!("excerpt (lines {ranges})")
                } else {
                    format!("excerpt (lines {ranges}; truncated ({placed_bytes} of {} excerpt bytes))", include.bytes)
                };
                format!(
                    "\n  included: {} file sha256 {} file bytes: {} placed: {}; excerpt sha256 {} excerpt bytes: {}",
                    evidence_include_display(include), file_sha256, file_bytes, placement, include.sha256, include.bytes
                )
            } else {
                let placement = if placed_bytes == include.bytes {
                    "whole".to_string()
                } else {
                    format!("truncated ({placed_bytes} bytes placed)")
                };
                format!(
                    "\n  included: {} sha256 {} bytes: {} placed: {}",
                    include.path, include.sha256, include.bytes, placement
                )
            }
        })
        .collect::<String>();
    let mut body = format!(
        "{}# {}\n\nevidence: ref {} @ {} (+{} included files){}\n\n{}",
        consult_review_prefix(result),
        consult_terminal_label(&consult.consult_id, terminal_phase, reason),
        evidence_ref,
        evidence_sha,
        includes.len(),
        include_lines,
        markdown
    );
    // Recovery instructions are not an error detail: keep them outside the
    // terminal label's truncation budget so a long backend error cannot erase
    // the source state or the owner's next action.
    if let Some(recovery) = result.get("specRefireRecovery").and_then(Value::as_str) {
        body.push_str(&format!("\n\n## Refire source recovery\n\n{recovery}\n"));
    }
    if let Some(report) = result.get("specLostDetailReport").and_then(Value::as_str) {
        body.push_str(&format!("\n\n{report}"));
    }
    if let Some(diagnostics) = diagnostics {
        let pretty =
            serde_json::to_string_pretty(&diagnostics).unwrap_or_else(|_| diagnostics.to_string());
        prefrontal_base::tracked_io::write(
            prefrontal_core::write_ledger::Domain::Artifacts,
            "",
            &diagnostics_path,
            pretty,
        )
        .map_err(|error| {
            format!(
                "write consult diagnostics {}: {error}",
                diagnostics_path.display()
            )
        })?;
        body.push_str(&format!(
            "## Diagnostics\n\nMechanical detail (agreement matrix, evidence refs, attempt bookkeeping) is in `{}`. Read it only when auditing the consult run itself.\n",
            diagnostics_path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("the sibling diagnostics file")
        ));
    }
    prefrontal_base::tracked_io::write(
        prefrontal_core::write_ledger::Domain::Artifacts,
        "",
        &path,
        body,
    )
    .map_err(|error| format!("write consult output {}: {error}", path.display()))?;
    Ok(path)
}

pub fn render_consult_markdown(result: &Value) -> (String, Option<Value>) {
    // Anything without the verdict-result shape (recovery skeletons, degraded
    // terminals) still gets the honest raw dump.
    let verdicts = result.get("verdicts").and_then(Value::as_array);
    let has_shape = verdicts.is_some()
        || result.get("narrative").is_some()
        || result.get("recommendation").is_some();
    if !has_shape {
        let mut raw_result = result.clone();
        if let Some(header) = raw_result.get_mut("header").and_then(Value::as_object_mut) {
            header.remove("reviewShortfall");
        }
        return (
            format!(
                "```json\n{}\n```\n",
                serde_json::to_string_pretty(&raw_result)
                    .unwrap_or_else(|_| raw_result.to_string())
            ),
            None,
        );
    }

    let mut out = String::new();
    if result["label"] == "partition_parent" {
        out.push_str(&partition_parent_report_header(result));
        out.push_str("\n\n");
    }
    let header = &result["header"];
    let seated = header["selectionMeta"]["seatedVariants"]
        .as_array()
        .map(|slots| {
            slots
                .iter()
                .filter_map(|slot| slot["routeKey"].as_str())
                .collect::<Vec<_>>()
                .join(", ")
        })
        .unwrap_or_default();
    if let Some(shortfall) = header["panelSeating"]["shortfallText"].as_str() {
        out.push_str(&format!("Panel: {shortfall}\n\n"));
    } else if let Some(summary) = header["panelSeating"]["summary"].as_str() {
        out.push_str(&format!("Panel: {summary}\n\n"));
    } else if !seated.is_empty() {
        out.push_str(&format!("Panel: {seated}\n\n"));
    }
    for seat in header["spendSwitches"].as_array().into_iter().flatten() {
        if let Some(model) = seat["model"].as_str() {
            out.push_str(&format!(
                "Spending limit reached: {model} took over, at no extra cost.\n\n"
            ));
        }
    }
    if let Some(sentinels) = result["sentinels"].as_array().filter(|s| !s.is_empty()) {
        let names = sentinels
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!("Sentinels: {names}\n\n"));
    }

    if let Some(narrative) = result["narrative"]
        .as_str()
        .filter(|n| !n.trim().is_empty())
    {
        out.push_str("## Synthesis\n\n");
        out.push_str(narrative.trim());
        out.push_str("\n\n");
    }
    if let Some(recommendation) = result["recommendation"]
        .as_array()
        .filter(|r| !r.is_empty())
    {
        out.push_str("## Recommendation\n\n");
        for entry in recommendation {
            out.push_str(&format!("- {}\n", recommendation_entry_text(entry)));
        }
        out.push('\n');
    }

    if let Some(verdicts) = verdicts.filter(|v| !v.is_empty()) {
        out.push_str("## Member verdicts\n\n");
        for verdict in verdicts {
            let member = verdict["member_id"].as_str().unwrap_or("unknown member");
            // Round arrives as a string in banked verdicts and a number elsewhere.
            let round = verdict["round"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| verdict["round"].to_string());
            let status = verdict["verdict_status"].as_str().unwrap_or("unknown");
            let status = if status == "partial" {
                "partial: stopped before submitting"
            } else {
                status
            };
            out.push_str(&format!("### {member} (round {round}, {status})\n\n"));
            if let Some(narrative) = verdict["narrative"]
                .as_str()
                .filter(|n| !n.trim().is_empty())
            {
                out.push_str(narrative.trim());
                out.push_str("\n\n");
            }
            if let Some(claims) = verdict["claims"].as_array().filter(|c| !c.is_empty()) {
                out.push_str("Claims:\n\n");
                for claim in claims {
                    // The wire field is VerdictClaim.statement; `text`/`claim` are older
                    // spellings kept for banked verdicts. Reading only the old names
                    // would drop every claim body and leave bare confidence/evidence bullets.
                    let text = claim["statement"]
                        .as_str()
                        .or_else(|| claim["text"].as_str())
                        .or_else(|| claim["claim"].as_str())
                        .unwrap_or("");
                    let confidence = claim["confidence"]
                        .as_f64()
                        .map(|c| format!(" ({c:.2})"))
                        .unwrap_or_default();
                    let refs = claim["evidence_refs"]
                        .as_array()
                        .map(|refs| {
                            refs.iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(", ")
                        })
                        .filter(|refs| !refs.is_empty())
                        .map(|refs| format!(" [{refs}]"))
                        .unwrap_or_default();
                    out.push_str(&format!("- {text}{confidence}{refs}\n"));
                }
                out.push('\n');
            }
            if let Some(gaps) = verdict["residual_gaps"]
                .as_array()
                .filter(|g| !g.is_empty())
            {
                out.push_str("Residual gaps:\n\n");
                for gap in gaps {
                    match gap.as_str() {
                        Some(text) => out.push_str(&format!("- {text}\n")),
                        None => out.push_str(&format!("- {gap}\n")),
                    }
                }
                out.push('\n');
            }
        }
    }

    // Everything mechanical stays available verbatim for diagnostics, minus the
    // prose fields already rendered above.
    let mut appendix = result.clone();
    if let Some(object) = appendix.as_object_mut() {
        object.remove("narrative");
        object.remove("recommendation");
        object.remove("verdicts");
    }
    (out, Some(appendix))
}
