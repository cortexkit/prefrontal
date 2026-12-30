//! Spec owner loop.

use super::mint::{mint_plan_digest, OWNER_PLAN_DIGEST_KEY};
use super::*;
use prefrontal_core::campaign::owner_answer::{
    match_owner_option, owner_answer_words, owner_option_suffix, picked_recovery_option,
    recovery_answer_keeps_parked, spec_recovery_kind, OWNER_LOOP_PARK_LABEL,
};
pub use prefrontal_core::campaign::owner_answer::{
    spec_recovery_recorded_option, strip_owner_loop_label_prefix,
};
use prefrontal_core::campaign::SpecRefireParkAsk;
use prefrontal_core_store::spec_status::SpecStatusCampaign;

pub(super) fn parse_spec_trajectory_prefix(
    campaign_id: &str,
    trajectory: Option<&str>,
) -> Result<Vec<u32>, ManagerOpError> {
    trajectory.map_or_else(
        || Ok(Vec::new()),
        |json| {
            serde_json::from_str(json).map_err(|error| {
                ManagerOpError::corrupt(format!(
                    "spec decision trajectory for {campaign_id}: {error}"
                ))
            })
        },
    )
}

impl CampaignService {
    pub fn record_owner_loop_escalation_wake(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        round: i64,
    ) {
        let campaign_id = &snapshot.consult.consult_id;
        let ask_id = spec_owner_loop_ask_id(snapshot, round);
        // A persisted question owns its inbox notice, including a held one.
        // Repair that source rather than posting a second campaign notice.
        match AskStore::get(ports.store().as_ref(), &ask_id) {
            Ok(Some(ask)) => {
                let _ = ports.store().ensure_campaign_ask_wake(&ask);
                return;
            }
            Err(_) => return,
            Ok(None) => {}
        }
        // New asks already own one initial reminder. Keep the older notice path
        // only for campaigns recorded before atomic ask wakes were introduced.
        if ports
            .store()
            .get_intent(&format!("ask-wake-{ask_id}"))
            .ok()
            .flatten()
            .is_some()
        {
            return;
        }
        let seating = self
            .spec_round_seat_honesty_context(ports, snapshot)
            .unwrap_or_default();
        let text = render_owner_loop_escalation_wake(campaign_id, round, &ask_id, seating.as_ref());
        let payload = match campaign_notify_payload(
            ports.store(),
            &snapshot.consult,
            campaign_id,
            "escalation_parked",
            "not_created",
            None,
            None,
            &text,
        ) {
            Ok(payload) => payload,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: owner-loop escalation scope read failed for {campaign_id}: {}",
                    error.message
                );
                return;
            }
        };
        if let Err(error) = self.record_spec_dispatch_caller_wake(
            ports,
            snapshot,
            format!("notify-owner-loop-escalation-{campaign_id}-r{round}"),
            payload,
        ) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: owner-loop escalation wake failed for {campaign_id}: {}",
                error.message
            );
        }
    }

    fn record_owner_loop_park_ack_wake(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        decision_round: i64,
        text: &str,
    ) -> Result<(), ManagerOpError> {
        let campaign_id = &snapshot.consult.consult_id;
        let payload = campaign_notify_payload(
            ports.store(),
            &snapshot.consult,
            campaign_id,
            "escalation_parked",
            "not_created",
            None,
            None,
            text,
        )?;
        self.record_spec_dispatch_caller_wake(
            ports,
            snapshot,
            format!("notify-owner-loop-park-consumed-{campaign_id}-r{decision_round}"),
            payload,
        )?;
        Ok(())
    }

    pub fn spec_owner_loop_trajectory_prefix(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        current_round: i64,
    ) -> Result<Vec<u32>, ManagerOpError> {
        if current_round <= 0 {
            return Ok(Vec::new());
        }
        let trajectory = ports
            .store()
            .preceding_spec_assessment_trajectory(campaign_id, current_round)
            .map_err(ManagerOpError::store)?;
        parse_spec_trajectory_prefix(campaign_id, trajectory.as_deref())
    }

    pub fn record_spec_owner_loop_decision(
        &self,
        ports: &dyn CampaignPorts,
        input: InsertSpecDecisionInput,
    ) -> Result<SpecDecisionRecord, ManagerOpError> {
        if let Some(existing) = ports
            .store()
            .matching_spec_decision(&input)
            .map_err(ManagerOpError::store)?
        {
            return Ok(existing);
        }
        ports
            .store()
            .insert_spec_decision(&input)
            .map_err(ManagerOpError::store)
    }

    pub fn record_owner_loop_assessment_and_verdict(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        round: i64,
        assessment: &ConvergenceAssessment,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        let verdict = match assessment.verdict {
            Verdict::Continue => SpecDecisionVerdict::Continue,
            Verdict::FoldAndMint => SpecDecisionVerdict::FoldAndMint,
            Verdict::Escalate => SpecDecisionVerdict::Escalate,
        };
        let trajectory_json = serde_json::to_string(&assessment.trajectory)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let chair_supply_ids_json =
            serde_json::to_string(assessment.chair_supply.as_deref().unwrap_or_default())
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        self.record_spec_owner_loop_decision(
            ports,
            InsertSpecDecisionInput {
                campaign_id: campaign_id.to_string(),
                round_index: round,
                kind: SpecDecisionKind::Assessment,
                verdict: Some(verdict),
                trigger: None,
                trajectory_json: trajectory_json.clone(),
                novelty_rate: Some(assessment.novelty_rate),
                chair_supply_ids_json: chair_supply_ids_json.clone(),
                section_citations_json: "[]".to_string(),
                payload_text: serde_json::to_string(assessment)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                actor: "aggregator".to_string(),
                created_at_ms: now,
            },
        )?;
        self.record_spec_owner_loop_decision(
            ports,
            InsertSpecDecisionInput {
                campaign_id: campaign_id.to_string(),
                round_index: round,
                kind: SpecDecisionKind::Verdict,
                verdict: Some(verdict),
                trigger: None,
                trajectory_json,
                novelty_rate: Some(assessment.novelty_rate),
                chair_supply_ids_json,
                section_citations_json: "[]".to_string(),
                payload_text: verdict.token().to_string(),
                actor: "module".to_string(),
                created_at_ms: now,
            },
        )?;
        Ok(())
    }

    pub fn record_raw_owner_loop_assessment_and_verdict(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        round: i64,
        trajectory: &[u32],
        raw: Option<&Value>,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        let proposed =
            raw.and_then(|raw| serde_json::from_value::<ConvergenceAssessment>(raw.clone()).ok());
        let verdict = proposed
            .as_ref()
            .map(|assessment| match assessment.verdict {
                Verdict::Continue => SpecDecisionVerdict::Continue,
                Verdict::FoldAndMint => SpecDecisionVerdict::FoldAndMint,
                Verdict::Escalate => SpecDecisionVerdict::Escalate,
            });
        let novelty_rate = proposed
            .as_ref()
            .map(|assessment| assessment.novelty_rate)
            .filter(|rate| rate.is_finite() && (0.0..=1.0).contains(rate));
        let chair_supply = proposed
            .as_ref()
            .and_then(|assessment| assessment.chair_supply.as_deref())
            .unwrap_or_default();
        let trajectory_json = serde_json::to_string(trajectory)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let chair_supply_ids_json = serde_json::to_string(chair_supply)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        self.record_spec_owner_loop_decision(
            ports,
            InsertSpecDecisionInput {
                campaign_id: campaign_id.to_string(),
                round_index: round,
                kind: SpecDecisionKind::Assessment,
                verdict,
                trigger: None,
                trajectory_json: trajectory_json.clone(),
                novelty_rate,
                chair_supply_ids_json: chair_supply_ids_json.clone(),
                section_citations_json: "[]".to_string(),
                payload_text: raw
                    .map(Value::to_string)
                    .unwrap_or_else(|| "null".to_string()),
                actor: "aggregator".to_string(),
                created_at_ms: now,
            },
        )?;
        self.record_spec_owner_loop_decision(
            ports,
            InsertSpecDecisionInput {
                campaign_id: campaign_id.to_string(),
                round_index: round,
                kind: SpecDecisionKind::Verdict,
                verdict,
                trigger: None,
                trajectory_json,
                novelty_rate,
                chair_supply_ids_json,
                section_citations_json: "[]".to_string(),
                payload_text: verdict.map_or_else(
                    || "MALFORMED".to_string(),
                    |verdict| verdict.token().to_string(),
                ),
                actor: "module".to_string(),
                created_at_ms: now,
            },
        )?;
        Ok(())
    }

    pub fn record_owner_loop_reask(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        round: i64,
        trajectory: &[u32],
        raw: Option<&Value>,
        reason: &str,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        let proposed =
            raw.and_then(|raw| serde_json::from_value::<ConvergenceAssessment>(raw.clone()).ok());
        let verdict = proposed
            .as_ref()
            .map(|assessment| match assessment.verdict {
                Verdict::Continue => SpecDecisionVerdict::Continue,
                Verdict::FoldAndMint => SpecDecisionVerdict::FoldAndMint,
                Verdict::Escalate => SpecDecisionVerdict::Escalate,
            });
        let chair_supply = proposed
            .as_ref()
            .and_then(|assessment| assessment.chair_supply.as_deref())
            .unwrap_or_default();
        self.record_spec_owner_loop_decision(
            ports,
            InsertSpecDecisionInput {
                campaign_id: campaign_id.to_string(),
                round_index: round,
                kind: SpecDecisionKind::Override,
                verdict,
                trigger: Some("reask".to_string()),
                trajectory_json: serde_json::to_string(trajectory)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                novelty_rate: proposed
                    .as_ref()
                    .map(|assessment| assessment.novelty_rate)
                    .filter(|rate| rate.is_finite() && (0.0..=1.0).contains(rate)),
                chair_supply_ids_json: serde_json::to_string(chair_supply)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                section_citations_json: "[]".to_string(),
                payload_text: reason.to_string(),
                actor: "module".to_string(),
                created_at_ms: now,
            },
        )?;
        Ok(())
    }

    pub fn record_owner_loop_override(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        round: i64,
        context: &OwnerLoopAssessmentContext,
        trigger: &str,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        self.record_spec_owner_loop_decision(
            ports,
            InsertSpecDecisionInput {
                campaign_id: campaign_id.to_string(),
                round_index: round,
                kind: SpecDecisionKind::Override,
                verdict: Some(SpecDecisionVerdict::Escalate),
                trigger: Some(trigger.to_string()),
                trajectory_json: serde_json::to_string(&context.assessment.trajectory)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                novelty_rate: Some(context.assessment.novelty_rate),
                chair_supply_ids_json: serde_json::to_string(
                    context
                        .assessment
                        .chair_supply
                        .as_deref()
                        .unwrap_or_default(),
                )
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                section_citations_json: "[]".to_string(),
                payload_text: format!("module override forced ESCALATE: {trigger}"),
                actor: "module".to_string(),
                created_at_ms: now,
            },
        )?;
        Ok(())
    }

    pub fn record_owner_loop_reask_after_invalid_assessment(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        round: i64,
        trajectory_prefix: Vec<u32>,
        findings: &[SpecFinding],
        known_sections: &[String],
        raw: Option<&Value>,
        reason: &str,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        let current_count =
            cluster_blocking_findings(findings, known_sections.iter().map(String::as_str)).len()
                as u32;
        let mut trajectory = trajectory_prefix;
        trajectory.push(current_count);
        self.record_raw_owner_loop_assessment_and_verdict(
            ports,
            campaign_id,
            round,
            &trajectory,
            raw,
            now,
        )?;
        self.record_owner_loop_reask(ports, campaign_id, round, &trajectory, raw, reason, now)
    }

    pub fn latest_owner_continue_grant(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
    ) -> Result<Option<OwnerContinueGrant>, ManagerOpError> {
        Ok(ports
            .store()
            .list_spec_decisions(campaign_id)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .rev()
            .filter(|decision| decision.kind == SpecDecisionKind::OwnerAnswer)
            .find_map(|decision| serde_json::from_str(&decision.payload_text).ok()))
    }

    pub fn owner_loop_round_report_path(folder: &Path, id: &str, round: i64) -> PathBuf {
        spec_report_path(folder, id, &owner_loop_report_filename(round, false))
    }

    pub(in crate::spec) fn owner_loop_decision_report_path(
        ports: &dyn CampaignPorts,
        report_folder: &Path,
        consult: &ConsultRecord,
        campaign: &CampaignRecord,
        round: i64,
    ) -> Result<PathBuf, ManagerOpError> {
        let name = Self::owner_loop_decision_report_name(ports, consult, campaign, round)?;
        Ok(spec_report_path(report_folder, &consult.consult_id, &name))
    }

    pub(super) fn owner_loop_decision_report_name(
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        campaign: &CampaignRecord,
        round: i64,
    ) -> Result<String, ManagerOpError> {
        // The zero-round candidate and the first completed review have the
        // same round number. Keep the candidate's report at its original path.
        let review = round == 0
            && campaign.spec_rounds_used > 0
            && campaign.refired_from.is_some()
            && AskStore::get(ports.store().as_ref(), &owner_loop_ask_id(consult, 0, true))
                .map_err(|error| ManagerOpError::store(error.to_string()))?
                .is_some()
            && ports
                .store()
                .list_spec_decisions(&campaign.campaign_id)
                .map_err(ManagerOpError::store)?
                .iter()
                .any(|decision| {
                    decision.trigger.as_deref().is_some_and(|trigger| {
                        trigger.starts_with(SPEC_MINT_ONLY_FIRE_TRIGGER_PREFIX)
                    })
                });
        Ok(owner_loop_report_filename(round, review))
    }

    pub fn render_rejected_slice_plan_report(
        &self,
        snapshot: &ConsultSnapshot,
        rejection: &SlicePlanRejected,
    ) -> String {
        let original_reply = snapshot
            .synthesis_result
            .as_ref()
            .map(|result| result.result_json.as_str());
        let reasked_reply = slice_plan_reask_attempts(snapshot)
            .into_iter()
            .max_by_key(|attempt| attempt.attempt_n)
            .and_then(|attempt| attempt.rejected_text.as_deref());
        let render_candidate = |reply: Option<&str>, source: &str| {
            let Some(reply) = reply else {
                return format!("No {source} slice-plan reply was recorded.");
            };
            let Some(value) = parse_consult_json(reply) else {
                return format!("The {source} slice-plan reply could not be decoded as JSON.");
            };
            let Some(candidate) = value.get("slice_plan") else {
                return format!("The {source} reply contained no slice_plan candidate.");
            };
            serde_json::to_string_pretty(candidate)
                .unwrap_or_else(|_| "The slice-plan candidate could not be rendered.".to_string())
        };
        let original_candidate = render_candidate(original_reply, "original");
        let reasked_candidate = render_candidate(reasked_reply, "re-asked");
        format!(
            "## Slice-plan rejection\n\nRejection class: `{}`\n\nRejection detail: {}\n\n### Original candidate slice plan\n\n```json\n{original_candidate}\n```\n\n### Re-asked candidate slice plan\n\n```json\n{reasked_candidate}\n```\n\n",
            rejection.class_tokens(),
            rejection.detail,
        )
    }

    pub fn owner_loop_round_start_sections(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        rounds: &[SpecRoundRecord],
    ) -> Option<BTreeMap<String, String>> {
        let last_round = rounds.iter().max_by_key(|round| round.round)?;
        let prior_round = rounds
            .iter()
            .filter(|round| round.round < last_round.round)
            .max_by_key(|round| round.round);
        if let Some(prior_round) = prior_round {
            return serde_json::from_str(&prior_round.accepted_sections_json).ok();
        }
        let draft = ports
            .store()
            .get_spec_draft_snapshot(&snapshot.consult.consult_id)
            .ok()
            .flatten()?;
        let validated = validate_spec_draft_snapshot_with_section_gate(
            PathBuf::from(&draft.draft_path),
            draft.draft_bytes,
            Some(&draft.draft_digest),
            false,
        )
        .ok()?;
        Some(spec_document_from_draft(&validated).sections)
    }

    pub fn render_owner_loop_fold_section_hashes(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        rounds: &[SpecRoundRecord],
        document: &SpecDocument,
    ) -> String {
        let start_sections = self.owner_loop_round_start_sections(ports, snapshot, rounds);
        let mut names = document.sections.keys().cloned().collect::<BTreeSet<_>>();
        if let Some(start_sections) = start_sections.as_ref() {
            names.extend(start_sections.keys().cloned());
        }
        let rows = names
            .iter()
            .map(|section| {
                let start = start_sections.as_ref().and_then(|sections| sections.get(section));
                let current = document.sections.get(section);
                let start_bytes = match (start_sections.is_some(), start) {
                    (false, _) => "not recorded".to_string(),
                    (true, Some(text)) => text.len().to_string(),
                    (true, None) => "—".to_string(),
                };
                let start_hash = match (start_sections.is_some(), start) {
                    (false, _) => "not recorded".to_string(),
                    (true, Some(text)) => {
                        format!("`{:x}`", Sha256::digest(text.as_bytes()))
                    }
                    (true, None) => "—".to_string(),
                };
                let current_bytes = current.map(|text| text.len().to_string()).unwrap_or_else(|| "—".to_string());
                let current_hash = current
                    .map(|text| format!("`{:x}`", Sha256::digest(text.as_bytes())))
                    .unwrap_or_else(|| "—".to_string());
                let changed = match (start, current) {
                    (Some(start), Some(current)) => (start != current).to_string(),
                    (Some(_), None) => "true".to_string(),
                    (None, Some(_)) if start_sections.is_some() => "true".to_string(),
                    _ => "unknown".to_string(),
                };
                format!(
                    "| {} | {start_bytes} | {start_hash} | {current_bytes} | {current_hash} | {changed} |",
                    section.replace('|', "\\|"),
                )
            })
            .collect::<Vec<_>>()
            .join("\n");
        format!(
            "## Fold section byte lengths and SHA-256 (start of last review round vs current fold)\n\n| Section | Start bytes | Start SHA-256 | Current bytes | Current SHA-256 | Changed |\n| --- | ---: | --- | ---: | --- | --- |\n{rows}\n\n"
        )
    }

    pub fn render_campaign_upstream_status(
        upstream: &prefrontal_base::worktree::CampaignUpstreamStatus,
    ) -> String {
        match upstream {
            prefrontal_base::worktree::CampaignUpstreamStatus::NoUpstream => {
                "upstream: no upstream".to_string()
            }
            prefrontal_base::worktree::CampaignUpstreamStatus::MissingLocally { reference } => {
                format!("upstream: `{reference}` (upstream ref missing locally)")
            }
            prefrontal_base::worktree::CampaignUpstreamStatus::Tracked(upstream) => {
                match (upstream.ahead, upstream.behind) {
                    (0, 0) => format!(
                        "upstream: `{}` at `{}` (equal)",
                        upstream.reference, upstream.sha
                    ),
                    (ahead, 0) => format!(
                        "upstream: `{}` at `{}` ({ahead} ahead)",
                        upstream.reference, upstream.sha
                    ),
                    (0, behind) => format!(
                        "upstream: `{}` at `{}` ({behind} behind)",
                        upstream.reference, upstream.sha
                    ),
                    (ahead, behind) => format!(
                        "upstream: `{}` at `{}` diverged ({ahead} ahead, {behind} behind)",
                        upstream.reference, upstream.sha
                    ),
                }
            }
        }
    }

    pub fn write_owner_loop_round_report(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_path: &Path,
        round: i64,
        context: Option<&OwnerLoopAssessmentContext>,
        findings: &[SpecFinding],
        campaign: &CampaignRecord,
        document: &SpecDocument,
        current_revised_sections: &BTreeSet<String>,
        owner_guidance: &[OwnerGuidanceDisposition],
        candidate_plan: Option<&SpecSlicePlan>,
        fold_budget: Option<&SpecFoldOverBudget>,
        slice_plan_rejection_report: Option<&str>,
    ) -> Result<(), ManagerOpError> {
        let known_sections = document.sections.keys().cloned().collect::<Vec<_>>();
        let decisions = ports
            .store()
            .list_spec_decisions(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        let rulings = campaign_normative_rulings(campaign, &decisions)?;
        let rounds = ports
            .store()
            .list_spec_rounds(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        let ruling_reconciliation = spec_ruling_reconciliation_report(
            &rulings,
            &document.sections,
            &rounds,
            current_revised_sections,
        );
        let seating = self.spec_round_seat_honesty_context(ports, snapshot)?;
        let assessment_honesty = render_spec_round_seat_honesty(seating.as_ref(), true);
        let assessment_honesty = (!assessment_honesty.is_empty())
            .then(|| format!("{assessment_honesty}\n\n"))
            .unwrap_or_default();
        let assessment = context
            .map(|context| serde_json::to_string_pretty(&context.assessment))
            .transpose()
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?
            .map(|json| format!("```json\n{json}\n```"))
            .unwrap_or_else(|| {
                "Owner-loop mode is off; no convergence assessment was supplied.".to_string()
            });
        let mut counts = prefrontal_core::campaign::SpecFindingCounts::default();
        for finding in findings {
            counts.increment(finding.category, finding.blocking);
        }
        let clusters =
            cluster_blocking_findings(findings, known_sections.iter().map(String::as_str)).len();
        let owner_guidance_report = render_owner_guidance_report(owner_guidance);
        let owner_guidance_report = (!owner_guidance_report.is_empty())
            .then(|| format!("{owner_guidance_report}\n\n"))
            .unwrap_or_default();
        let refused_revisions = context
            .map(|context| render_refused_revisions(&context.refused_revisions))
            .unwrap_or_default();
        let budget_report = fold_budget.map(|refusal| {
            let sections = refusal.sections.iter().map(|section| format!(
                "| {} | {} | {:+} | {} |",
                section.section,
                format_fold_budget_bytes(section.bytes),
                section.delta_bytes,
                if refusal.exempt_sections.contains(&section.section) { "exempt" } else { "counted" },
            )).collect::<Vec<_>>().join("\n");
            format!(
                "## Fold budget park\n\n{}\n\nBytes over ceiling: {}.\n\nCandidate: {}\n\n| Section | Bytes | Delta bytes | Budget treatment |\n| --- | ---: | ---: | --- |\n{sections}\n\n",
                spec_size_line(refusal.raw_bytes, refusal.total_bytes, refusal.ceiling_bytes, refusal.exempt_bytes, &refusal.exempt_sections),
                format_fold_budget_bytes(refusal.total_bytes.saturating_sub(refusal.ceiling_bytes)),
                refusal.candidate_path.as_deref().unwrap_or("fold-candidate-over-budget.md"),
            )
        }).unwrap_or_default();
        // The decision report is the owner's full record, not a cluster summary:
        // retain each finding's own category, section and evidence question.
        let full_findings = findings
            .iter()
            .map(render_spec_raw_finding)
            .collect::<Vec<_>>()
            .join("\n");
        let integration_pin = match campaign.integration_ref.as_deref() {
            Some(reference) => {
                let resolved = resolve_campaign_integration_ref(&snapshot.consult.repository_root(), reference)?;
                let upstream = Self::render_campaign_upstream_status(&resolved.upstream);
                format!("## Resolved integration pin\n\nintegration_ref: `{reference}`\n\ncommit SHA: `{}`\n\n{upstream}\n\n", resolved.sha)
            }
            None => format!("## Resolved integration pin\n\nintegration_ref: none (repository HEAD)\n\ncommit SHA: `{}`\n\n", snapshot.consult.evidence_head_sha.as_deref().unwrap_or(&campaign.frozen_base_sha)),
        };
        let candidate_plan_report = if let Some(rejection_report) = slice_plan_rejection_report {
            rejection_report.to_string()
        } else {
            candidate_plan
                .map(serde_json::to_string_pretty)
                .transpose()
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?
                .map(|plan| format!("## Candidate slice plan\n\n```json\n{plan}\n```\n\n"))
                .unwrap_or_else(|| "## Candidate slice plan\n\nNo machine slice plan was supplied; mint still requires one.\n\n".to_string())
        };
        let criteria_report =
            super::plan_carry::render_criteria_not_carried(&rounds, round, candidate_plan);
        let fold_section_hash_report = slice_plan_rejection_report
            .map(|_| self.render_owner_loop_fold_section_hashes(ports, snapshot, &rounds, document))
            .unwrap_or_default();
        let folded_document_heading = if slice_plan_rejection_report.is_some() {
            "## Corrected folded spec document"
        } else {
            "## Folded spec document"
        };
        let fold_room_warning = spec_ruling_room_warning(document)
            .map(|warning| format!("{warning}\n\n"))
            .unwrap_or_default();
        let fold_size = spec_fold_size_line(document);
        let report_body = format!(
            "# Spec owner decision: {} round {round}\n\n{fold_size}\n\n## Convergence assessment\n\n{assessment_honesty}{assessment}\n\nRaw findings: {}; blocking: {}; blocking clusters: {clusters}.\n\n{budget_report}{owner_guidance_report}{refused_revisions}{ruling_reconciliation}\n\n## Full findings\n\n{full_findings}\n\n{integration_pin}{criteria_report}{candidate_plan_report}{fold_section_hash_report}{folded_document_heading}\n\n{fold_room_warning}{}\n",
            snapshot.consult.consult_id,
            counts.total,
            counts.blocking,
            render_spec_document_report(document),
        );
        if let Some(directory) = report_path.parent() {
            std::fs::create_dir_all(directory).map_err(|error| {
                ManagerOpError::executor(format!(
                    "create owner-loop report directory {}: {error}",
                    directory.display()
                ))
            })?;
        }
        prefrontal_base::tracked_io::write(
            prefrontal_core::write_ledger::Domain::Artifacts,
            &snapshot.consult.consult_id,
            report_path,
            report_body,
        )
        .map_err(|error| {
            ManagerOpError::executor(format!(
                "write owner-loop report {}: {error}",
                report_path.display()
            ))
        })?;
        Ok(())
    }

    pub fn create_owner_loop_escalation_ask(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
        round: i64,
        context: &OwnerLoopAssessmentContext,
        findings: &[SpecFinding],
        campaign: &CampaignRecord,
        document: &SpecDocument,
        current_revised_sections: &BTreeSet<String>,
        owner_guidance: &[OwnerGuidanceDisposition],
        candidate_plan: Option<&SpecSlicePlan>,
        trigger: Option<&str>,
        unexpired_grant_through: Option<i64>,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        let ask_id = spec_owner_loop_ask_id(snapshot, round);
        if AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            return Ok(());
        }
        let ask = self.build_owner_loop_escalation_ask(
            ports,
            snapshot,
            report_folder,
            round,
            context,
            findings,
            campaign,
            document,
            current_revised_sections,
            owner_guidance,
            candidate_plan,
            trigger,
            unexpired_grant_through,
            now,
        )?;
        ports
            .store()
            .record_spec_convergence_ask(&ask, round)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(())
    }

    pub(super) fn build_owner_loop_escalation_ask(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        report_folder: &Path,
        round: i64,
        context: &OwnerLoopAssessmentContext,
        findings: &[SpecFinding],
        campaign: &CampaignRecord,
        document: &SpecDocument,
        current_revised_sections: &BTreeSet<String>,
        owner_guidance: &[OwnerGuidanceDisposition],
        candidate_plan: Option<&SpecSlicePlan>,
        trigger: Option<&str>,
        unexpired_grant_through: Option<i64>,
        now: i64,
    ) -> Result<RecordAskInput, ManagerOpError> {
        let parent = snapshot
            .consult
            .caller_session
            .clone()
            .ok_or_else(|| ManagerOpError::corrupt("spec caller session is missing"))?;
        let report_path = Self::owner_loop_decision_report_path(
            ports,
            report_folder,
            &snapshot.consult,
            campaign,
            round,
        )?;
        self.write_owner_loop_round_report(
            ports,
            snapshot,
            &report_path,
            round,
            Some(context),
            findings,
            campaign,
            document,
            current_revised_sections,
            owner_guidance,
            candidate_plan,
            None,
            None,
        )?;
        let seating = self.spec_round_seat_honesty_context(ports, snapshot)?;
        let mut question = render_owner_loop_escalation_ask(
            &snapshot.consult.consult_id,
            round,
            context,
            findings,
            trigger,
            unexpired_grant_through,
            &report_path,
            seating.as_ref(),
        );
        if trigger == Some(GATHER_NONE_SUCCEEDED_TRIGGER) {
            let included = ports
                .store()
                .list_consult_evidence(&snapshot.consult.consult_id, None)
                .map_err(ManagerOpError::store)?
                .iter()
                .filter(|unit| unit.kind == "include")
                .count();
            question = format!(
                "No gather succeeded; the review ran on {included} included files only. The aggregator voted to fold and mint, and that needs your decision.\n\n{question}"
            );
        }
        if !context.refused_revisions.is_empty() {
            let sections = context
                .refused_revisions
                .keys()
                .map(|section| format!("`{section}`"))
                .collect::<Vec<_>>()
                .join(", ");
            question.push_str(&format!(
                "\n\nThe merge also rewrote {sections}, but that text was not taken. The report shows it and says why."
            ));
        }
        let rounds = ports
            .store()
            .list_spec_rounds(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?;
        if let Some(note) =
            super::plan_carry::criteria_not_carried_note(&rounds, round, candidate_plan)
        {
            question.push_str(&format!("\n\n{note}"));
        }
        if let Some(note) = unusable_plan_note(ports, snapshot, campaign, document, candidate_plan)?
        {
            question.push_str(&format!("\n\n{note}"));
        }
        if trigger == Some(MINT_OWNER_DECISION_TRIGGER) {
            question = format!(
                "mint: owner decides. The aggregator voted to fold and mint. Inspect the candidate slice plan and corrected fold in {} before authorizing mint.\n\n{question}",
                report_path.display()
            );
        }
        let offered_rounds = context.assessment.continue_rounds.unwrap_or(1).max(1);
        let ask_options = owner_loop_ask_options(
            OwnerLoopAskKind::Convergence,
            &snapshot.consult.consult_id,
            offered_rounds,
        )
        .into_iter()
        .map(|option| AskOption {
            recommended: (option.answer == OwnerLoopAnswer::Park).then_some(true),
            label: option.label,
            description: None,
            tradeoff: None,
        })
        .collect::<Vec<_>>();
        Ok(RecordAskInput {
            request_id: Some(spec_owner_loop_ask_id(snapshot, round)),
            recipient_kind: AskRecipientKind::ParentSession,
            asker_session_id: snapshot.consult.consult_id.clone(),
            task_id: Some(snapshot.consult.consult_id.clone()),
            parent_session_id: Some(parent),
            owner_instance_id: Some("broca".to_string()),
            question,
            context: Some(format!(
                "Owner-loop decision for spec round {round}; full findings remain in {}.",
                report_path.display()
            )),
            why_it_matters: Some(
                "Silence parks the fold for chair rulings; it never spends another round or mints."
                    .to_string(),
            ),
            reversibility: Some(0.8),
            scope: Some("spec convergence decision".to_string()),
            material_damage: Some(false),
            refs: Some(vec![format!("campaign:{}", snapshot.consult.consult_id)]),
            default_decision: Some(OWNER_LOOP_PARK_LABEL.to_string()),
            silence_policy: Some(AskSilencePolicy {
                mode: SilencePolicyMode::VetoWindow,
                wait_until: Some(now.saturating_add(OWNER_LOOP_ASK_EXPIRY_MS)),
                effective_autonomy: 0.0,
            }),
            options: Some(ask_options),
            answer_kind: Some(AskAnswerKind::Single),
            urgency: Some(AskUrgency::High),
            blocking: Some(true),
            asked_at: Some(now),
        })
    }

    pub fn create_fold_over_budget_ask(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        round: i64,
        refusal: &SpecFoldOverBudget,
        report_path: &Path,
        now: i64,
    ) -> Result<(), ManagerOpError> {
        let ask_id = format!("owner-loop-{}-r{round}", snapshot.consult.consult_id);
        if AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .is_some()
        {
            return Ok(());
        }
        let parent = snapshot
            .consult
            .caller_session
            .clone()
            .ok_or_else(|| ManagerOpError::corrupt("spec caller session is missing"))?;
        let instruction = fold_over_budget_instruction(refusal);
        let candidate = refusal
            .candidate_path
            .as_deref()
            .unwrap_or("the persisted fold-candidate-over-budget.md");
        let table = owner_loop_ask_options(
            OwnerLoopAskKind::FoldBudget,
            &snapshot.consult.consult_id,
            1,
        );
        let label_of = |answer: OwnerLoopAnswer| {
            table
                .iter()
                .find(|option| option.answer == answer)
                .map(|option| option.label.clone())
                .expect("fold-budget option table names every decision")
        };
        let mint_label = label_of(OwnerLoopAnswer::MintOverCeiling);
        let split_label = label_of(OwnerLoopAnswer::SplitCampaign);
        let refire_label = label_of(OwnerLoopAnswer::RefireWithConsolidatingRulings);
        let question = format!(
            "The aggregator's consolidated fold is still over budget after its one re-ask. {instruction}\n\nCandidate is on disk at {candidate}. Full findings and convergence facts: {}.\n\n1. `{mint_label}` proceeds through the real mint gates with this fold; it stamps the campaign unrefireable and later defects require a hand repair.\n2. `{split_label}` keeps this campaign parked while you cut fresh campaign drafts by hand. Review the boundary: an entangled spec can cut into incoherent campaigns (the ck-bus 0-5 cut retained 25 `sentinel` mentions of slices 6-10).\n3. `{refire_label}` keeps this campaign parked and makes it eligible for a rounds refire. Then YOU fire: {} (optional inline rulings in prompt, with rounds in its front matter). The refire starts from the over-budget candidate, not the original draft; rulings in your answer auto-import. Use the `replace-section` ruling form for a verbatim whole-section replacement to consolidate a section without tripping the shrink guard. This does not mint or automatically start another round; a plan-only refire (rounds: 0) is not available from this ask.",
            report_path.display(),
            render_spec_refire_command(&snapshot.consult.consult_id),
        );
        AskStore::record(
            ports.store().as_ref(),
            &RecordAskInput {
                request_id: Some(ask_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: snapshot.consult.consult_id.clone(),
                task_id: Some(snapshot.consult.consult_id.clone()),
                parent_session_id: Some(parent),
                owner_instance_id: Some("broca".to_string()),
                question,
                context: Some(format!(
                    "{FOLD_BUDGET_ASK_CONTEXT_PREFIX} terminal park for round {round}; the one consolidation re-ask is spent and the candidate is persisted at {candidate}; full findings remain in {}.",
                    report_path.display()
                )),
                why_it_matters: Some(
                    "The campaign cannot silently accept a fold that exceeds the refire intake ceiling."
                        .to_string(),
                ),
                reversibility: Some(0.8),
                scope: Some("spec fold byte budget".to_string()),
                material_damage: Some(false),
                refs: Some(vec![format!(
                    "campaign:{}",
                    snapshot.consult.consult_id
                )]),
                default_decision: Some(split_label.clone()),
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::VetoWindow,
                    wait_until: Some(now.saturating_add(OWNER_LOOP_ASK_EXPIRY_MS)),
                    effective_autonomy: 0.0,
                }),
                options: Some(vec![
                    AskOption {
                        label: mint_label,
                        description: Some(
                            "Proceed through the real mint gates and stamp this lineage unrefireable."
                                .to_string(),
                        ),
                        tradeoff: Some(
                            "Later spec defects require a hand repair because this fold cannot be refired."
                                .to_string(),
                        ),
                        recommended: None,
                    },
                    AskOption {
                        label: split_label,
                        description: Some(
                            "Cut a fresh campaign, but review the boundary for entangled obligations."
                                .to_string(),
                        ),
                        tradeoff: Some(
                            "An incoherent cut can leave cross-campaign requirements such as ck-bus sentinel mentions without an owner."
                                .to_string(),
                        ),
                        recommended: Some(true),
                    },
                    AskOption {
                        label: refire_label,
                        description: Some(
                            "Keep parked until you refire from the over-budget candidate with consolidating rulings; use replace-section for verbatim whole-section replacement.".to_string(),
                        ),
                        tradeoff: Some(
                            "Runs another review campaign when you fire it; the resulting fold must meet the byte ceiling.".to_string(),
                        ),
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
        Ok(())
    }

    pub async fn spec_drive_owner_loop_parked_seam(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<OwnerLoopParkDrive, ManagerOpError> {
        let campaign = ports
            .store()
            .get_campaign(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("spec campaign is missing"))?;
        if campaign.holding_reason != Some(SpecHoldingReason::EscalationParked) {
            return Ok(OwnerLoopParkDrive::NotParked);
        }
        ports
            .store()
            .settle_spec_parked_attempts(&campaign.campaign_id, now_ms())
            .map_err(ManagerOpError::store)?;
        let decision_round = snapshot.consult.round.saturating_sub(1).max(0);
        let ask_id = spec_owner_loop_ask_id(snapshot, decision_round);
        let now = now_ms();
        let ask = AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        // While a refire is preparing to replace this campaign, settle answers
        // that keep it parked. Do not start another review round or mint a fold.
        let accepted_answer_pending = ask.as_ref().is_some_and(|ask| {
            ask.answer.is_some()
                && ask.consumed_at.is_none()
                && ask.canceled_at.is_none()
                && ask.auto_proceeded_at.is_none()
                && spec_owner_answer_is_park(ask)
        });
        if !accepted_answer_pending
            && ports
                .store()
                .live_spec_refire_successor(&campaign.campaign_id)
                .map_err(ManagerOpError::store)?
                .is_some()
        {
            return Ok(OwnerLoopParkDrive::Waiting);
        }
        let Some(mut ask) = ask else {
            let assessment = ports
                .store()
                .latest_spec_round_decision(&campaign.campaign_id, decision_round, SpecDecisionKind::Assessment)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "escalation_parked campaign {} has no assessment decision for round {decision_round}",
                        campaign.campaign_id
                    ))
                })
                .and_then(|decision| {
                    serde_json::from_str::<ConvergenceAssessment>(&decision.payload_text)
                        .map_err(|error| {
                            ManagerOpError::corrupt(format!(
                                "owner-loop assessment for round {decision_round}: {error}"
                            ))
                        })
                })?;
            let round = ports
                .store()
                .list_spec_rounds(&campaign.campaign_id)
                .map_err(ManagerOpError::store)?
                .into_iter()
                .find(|round| round.round == decision_round)
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "escalation_parked campaign {} has no spec round {decision_round}",
                        campaign.campaign_id
                    ))
                })?;
            let findings = serde_json::from_str::<Vec<SpecFinding>>(&round.findings_json).map_err(
                |error| {
                    ManagerOpError::corrupt(format!(
                        "spec findings for owner-loop round {decision_round}: {error}"
                    ))
                },
            )?;
            let document = stored_spec_document(&campaign)?;
            let known_sections = document.sections.keys().cloned().collect::<Vec<_>>();
            let context = OwnerLoopAssessmentContext {
                refused_revisions: BTreeMap::new(),
                ledger: owner_loop_round_ledger(
                    &findings,
                    &known_sections,
                    // Absent chair_supply is no claim: the ledger marks come from
                    // the findings themselves, so an empty citation list is right.
                    assessment.chair_supply.as_deref().unwrap_or(&[]),
                    assessment.trajectory.clone(),
                ),
                assessment,
            };
            let unexpired_grant_through = self
                .latest_owner_continue_grant(ports, &campaign.campaign_id)?
                .map(|grant| grant.through_round)
                .filter(|through| *through > decision_round);
            let aggregate = serde_json::from_str::<SpecAggregatorReply>(&round.aggregator_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            let folder = self.report_folder(ports, &snapshot.consult).await;
            self.create_owner_loop_escalation_ask(
                ports,
                snapshot,
                &folder.path,
                decision_round,
                &context,
                &findings,
                &campaign,
                &document,
                &BTreeSet::new(),
                &owner_guidance_from_validation(&round.validation_json),
                aggregate.slice_plan.as_ref(),
                Some("legacy_dispatch_migration"),
                unexpired_grant_through,
                now,
            )?;
            return Ok(OwnerLoopParkDrive::Waiting);
        };
        let default_due = if let Some(until) = owner_loop_veto_deadline(&ask).filter(|until| {
            ask.answer.is_none() && ask.auto_proceeded_at.is_none() && *until <= now
        }) {
            owner_available_ms(ports.store().as_ref(), &ask, ask.asked_at, now)?
                >= until.saturating_sub(ask.asked_at).max(1)
        } else {
            false
        };
        let expired = if ask.answer.is_none() && ask.auto_proceeded_at.is_none() && default_due {
            if AskStore::mark_auto_proceeded(ports.store().as_ref(), &ask_id, now)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
            {
                true
            } else {
                // An answer may have landed between the read and the default write.
                let Some(current) = AskStore::get(ports.store().as_ref(), &ask_id)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?
                else {
                    return Ok(OwnerLoopParkDrive::Waiting);
                };
                ask = current;
                ask.auto_proceeded_at.is_some()
            }
        } else {
            ask.auto_proceeded_at.is_some()
        };
        let Some(answer_text) = ask
            .answer
            .as_deref()
            .or(expired.then_some(OWNER_LOOP_PARK_LABEL))
        else {
            return Ok(OwnerLoopParkDrive::Waiting);
        };
        let latest_assessment = ports
            .store()
            .latest_spec_round_decision(
                &campaign.campaign_id,
                decision_round,
                SpecDecisionKind::Assessment,
            )
            .map_err(ManagerOpError::store)?;
        // Only text beyond the offered option is owner-authored guidance. The
        // option itself contains process instructions and must never become a ruling.
        let mut guidance = None;
        let answer = if expired {
            OwnerLoopAnswer::Park
        } else {
            let raw_answer = answer_text;
            let offered = latest_assessment
                .as_ref()
                .and_then(|decision| {
                    serde_json::from_str::<ConvergenceAssessment>(&decision.payload_text).ok()
                })
                .and_then(|assessment| assessment.continue_rounds)
                .unwrap_or(1);
            let kind = owner_loop_ask_kind_from_context(ask.context.as_deref());
            let parsed = resolve_owner_loop_ask_answer(
                kind,
                &snapshot.consult.consult_id,
                offered,
                raw_answer,
            );
            match parsed {
                Ok(answer) => {
                    guidance = owner_loop_answer_guidance(
                        raw_answer,
                        &owner_loop_ask_options(kind, &snapshot.consult.consult_id, offered),
                    );
                    answer
                }
                Err(reason) => {
                    let trajectory_json = latest_assessment
                        .as_ref()
                        .map(|decision| decision.trajectory_json.clone())
                        .unwrap_or_else(|| "[]".to_string());
                    let novelty_rate = latest_assessment
                        .as_ref()
                        .and_then(|decision| decision.novelty_rate);
                    let chair_supply_ids_json = latest_assessment
                        .as_ref()
                        .map(|decision| decision.chair_supply_ids_json.clone())
                        .unwrap_or_else(|| "[]".to_string());
                    ports
                        .store()
                        .reask_spec_owner_answer(
                            &InsertSpecDecisionInput {
                                campaign_id: campaign.campaign_id.clone(),
                                round_index: decision_round,
                                kind: SpecDecisionKind::Override,
                                verdict: None,
                                trigger: Some("owner_answer_reask".to_string()),
                                trajectory_json,
                                novelty_rate,
                                chair_supply_ids_json,
                                section_citations_json: "[]".to_string(),
                                payload_text: json!({
                                    "decision": "reask",
                                    "status": "REASK",
                                    "answer": raw_answer,
                                    "reason": reason,
                                })
                                .to_string(),
                                actor: "module".to_string(),
                                created_at_ms: now,
                            },
                            &ask_id,
                            raw_answer,
                            now,
                            now.saturating_add(OWNER_LOOP_ASK_EXPIRY_MS),
                        )
                        .map_err(ManagerOpError::store)?;
                    return Ok(OwnerLoopParkDrive::Waiting);
                }
            }
        };
        // A fold or mint decision is recorded with the clusters still unresolved in
        // the decision round, and an over-ceiling mint stamps the fold's size. Both
        // read durable state here, before anything is written: an unreadable fold,
        // round history or round findings refuses the answer, which stays answered
        // and is applied again on a later drive, rather than recording a decision
        // that claims no unresolved clusters.
        let fold_decision = match answer {
            OwnerLoopAnswer::FoldAndMint | OwnerLoopAnswer::MintOverCeiling => {
                let document = stored_spec_document(&campaign)?;
                let unresolved_cluster_ids = self.owner_fold_unresolved_cluster_ids(
                    ports,
                    &campaign,
                    decision_round,
                    &document,
                )?;
                let plan_digest =
                    self.owner_answered_plan_digest(ports, snapshot, decision_round, &document)?;
                Some((document, unresolved_cluster_ids, plan_digest))
            }
            _ => None,
        };
        let payload = match answer {
            OwnerLoopAnswer::Continue(rounds) => serde_json::to_string(&OwnerContinueGrant {
                decision: "continue".to_string(),
                rounds,
                through_round: snapshot.consult.round + i64::from(rounds) - 1,
            })
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
            OwnerLoopAnswer::FoldAndMint | OwnerLoopAnswer::MintOverCeiling => {
                let (unresolved_cluster_ids, plan_digest) = fold_decision
                    .as_ref()
                    .map(|(_, ids, digest)| (ids.clone(), digest.clone()))
                    .unwrap_or_default();
                json!({
                    "decision": if answer == OwnerLoopAnswer::MintOverCeiling { "mint_over_ceiling" } else { "fold_and_mint" },
                    "answer":answer_text,
                    "unresolved_cluster_ids": unresolved_cluster_ids,
                    (OWNER_PLAN_DIGEST_KEY): plan_digest,
                })
                .to_string()
            }
            OwnerLoopAnswer::SplitCampaign => json!({
                "decision":"split_campaign",
                "answer":answer_text,
                "expired":false,
            })
            .to_string(),
            OwnerLoopAnswer::RefireWithConsolidatingRulings => json!({
                "decision":"refire_with_consolidating_rulings",
                "answer":answer_text,
                "ruling_text": guidance,
                "expired":false,
            })
            .to_string(),
            OwnerLoopAnswer::Park if expired => json!({
                "decision":"park",
                "resolution":"COERCED",
                "coercion_reason":"ask_expired",
                "expired":true,
            })
            .to_string(),
            OwnerLoopAnswer::Park => json!({
                "decision":"park",
                "answer":answer_text,
                "ruling_text": guidance,
                "expired":false,
            })
            .to_string(),
        };
        let trajectory_json = latest_assessment
            .as_ref()
            .map(|decision| decision.trajectory_json.clone())
            .unwrap_or_else(|| "[]".to_string());
        let novelty_rate = latest_assessment
            .as_ref()
            .and_then(|decision| decision.novelty_rate);
        let chair_supply_ids_json = latest_assessment
            .as_ref()
            .map(|decision| decision.chair_supply_ids_json.clone())
            .unwrap_or_else(|| "[]".to_string());
        let verdict = match answer {
            OwnerLoopAnswer::Continue(_) => Some(SpecDecisionVerdict::Continue),
            OwnerLoopAnswer::FoldAndMint | OwnerLoopAnswer::MintOverCeiling => {
                Some(SpecDecisionVerdict::FoldAndMint)
            }
            OwnerLoopAnswer::SplitCampaign
            | OwnerLoopAnswer::RefireWithConsolidatingRulings
            | OwnerLoopAnswer::Park => Some(SpecDecisionVerdict::Escalate),
        };
        let answer_time_ruling = if owner_loop_answer_continues_rounds(&answer) {
            guidance.clone().map(|text| {
                (
                    text,
                    prefrontal_core_store::OWNER_LOOP_GUIDANCE_RULING_SOURCE,
                )
            })
        } else {
            guidance
                .clone()
                .map(|text| (text, prefrontal_core_store::OWNER_LOOP_ANSWER_RULING_SOURCE))
        };
        // The citations are stored with the decision, so a ruling on an unreadable
        // document refuses the answer rather than recording that it cites nothing.
        let section_citations = match answer_time_ruling.as_ref() {
            Some((ruling_text, _)) => {
                let known_sections = spec_section_names(&stored_spec_document(&campaign)?);
                normative_ruling_cited_sections(
                    &SpecNormativeRuling {
                        id: ask_id.clone(),
                        question: String::new(),
                        answer: ruling_text.clone(),
                        round_index: Some(decision_round),
                        recorded_at_ms: Some(now),
                        cited_sections: None,
                    },
                    known_sections.iter().map(String::as_str),
                )
            }
            None => Default::default(),
        };
        let section_citations_json = serde_json::to_string(&section_citations)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let owner_decision = InsertSpecDecisionInput {
            campaign_id: campaign.campaign_id.clone(),
            round_index: decision_round,
            kind: SpecDecisionKind::OwnerAnswer,
            verdict,
            trigger: expired.then(|| "COERCED:ask_expired".to_string()),
            trajectory_json,
            novelty_rate,
            chair_supply_ids_json,
            section_citations_json,
            payload_text: payload,
            actor: if expired { "module" } else { "campaign_owner" }.to_string(),
            created_at_ms: now,
        };
        if ask.answer.is_some() && !expired {
            ports
                .store()
                .consume_spec_owner_answer_with_ruling(
                    &owner_decision,
                    &ask_id,
                    answer_text,
                    ask.answered_by.as_deref(),
                    now,
                    answer_time_ruling.as_ref().map(|(text, _)| text.as_str()),
                    answer_time_ruling.as_ref().map_or(
                        prefrontal_core_store::OWNER_LOOP_ANSWER_RULING_SOURCE,
                        |(_, source)| source,
                    ),
                )
                .map_err(ManagerOpError::store)?;
            // A caller-stamped answer already received its acknowledgement in the
            // tool reply. Queuing another copy can deliver a stale park instruction
            // after that caller has refired. Unstamped operator answers need a wake.
            if answer == OwnerLoopAnswer::Park
                && !owner_loop_answer_has_caller_reply(
                    ask.answered_by.as_deref(),
                    snapshot.consult.caller_session.as_deref(),
                )
            {
                let ruling_count = answer_time_ruling
                    .as_ref()
                    .map_or(0, |(text, _)| recorded_chair_ruling_count(text));
                let text = render_owner_loop_park_ack(&campaign.campaign_id, ruling_count);
                self.record_owner_loop_park_ack_wake(ports, snapshot, decision_round, &text)?;
            }
        } else {
            self.record_spec_owner_loop_decision(ports, owner_decision)?;
        }
        ports.rearm_recovery(RecoveryRearmSite::SpecOwnerAnswer);
        match answer {
            OwnerLoopAnswer::Continue(_) => {
                let resumed_phase = ports
                    .store()
                    .resume_spec_escalation(&campaign.campaign_id, now)
                    .map_err(ManagerOpError::store)?;
                if resumed_phase.is_some() {
                    self.rearm_spec_dispatch_reprobes_for_campaign(
                        ports,
                        &campaign.campaign_id,
                        now,
                    );
                }
                Ok(match resumed_phase {
                    // Fanout can keep driving a pre-seated panel in the same
                    // phase. Round-zero seating must read the new phase first.
                    Some(CampaignPhase::Fanout) => OwnerLoopParkDrive::Resume,
                    Some(_) => OwnerLoopParkDrive::Advanced,
                    None => OwnerLoopParkDrive::Waiting,
                })
            }
            OwnerLoopAnswer::FoldAndMint | OwnerLoopAnswer::MintOverCeiling => {
                if let Some((document, ..)) = fold_decision
                    .as_ref()
                    .filter(|_| answer == OwnerLoopAnswer::MintOverCeiling)
                {
                    ports
                        .store()
                        .stamp_spec_refire_blocked(
                            &campaign.campaign_id,
                            &spec_document_size_line(document),
                            now,
                        )
                        .map_err(ManagerOpError::store)?;
                }
                if ports
                    .store()
                    .fold_spec_escalation(&campaign.campaign_id, decision_round, now)
                    .map_err(ManagerOpError::store)?
                {
                    self.rearm_spec_dispatch_reprobes_for_campaign(
                        ports,
                        &campaign.campaign_id,
                        now,
                    );
                    Ok(OwnerLoopParkDrive::Advanced)
                } else {
                    Ok(OwnerLoopParkDrive::Waiting)
                }
            }
            OwnerLoopAnswer::SplitCampaign
            | OwnerLoopAnswer::RefireWithConsolidatingRulings
            | OwnerLoopAnswer::Park => Ok(OwnerLoopParkDrive::Waiting),
        }
    }

    /// Digest of the plan the owner's question showed. A fold resumes from the synthesis
    /// row once there is one, and from the decision round's merge reply before that, so
    /// the question read the same place. `None` when it said that there is no plan.
    fn owner_answered_plan_digest(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        decision_round: i64,
        document: &SpecDocument,
    ) -> Result<Option<String>, ManagerOpError> {
        let reply = match snapshot.synthesis_result.as_ref() {
            Some(result) => Some(result.result_json.clone()),
            None => ports
                .store()
                .list_spec_rounds(&snapshot.consult.consult_id)
                .map_err(ManagerOpError::store)?
                .into_iter()
                .find(|round| round.round == decision_round)
                .map(|round| round.aggregator_json),
        };
        reply
            .and_then(|reply| serde_json::from_str::<Value>(&reply).ok())
            .and_then(|reply| {
                serde_json::from_value::<SpecSlicePlan>(reply["slice_plan"].clone()).ok()
            })
            .map(|plan| mint_plan_digest(&plan, document))
            .transpose()
    }

    /// Cluster ids of the blocking findings an owner fold or mint decision leaves
    /// unresolved in `decision_round`. A store error reading round history and a
    /// findings column that does not decode are returned as errors: an empty list
    /// here would become a durable decision claiming nothing was left unresolved.
    /// A decision round with no stored row is a real case, not lost state: a mint-only
    /// refire runs no review round, and when its document's mint policy is `owner`,
    /// `hold_spec_mint_for_owner` parks the generated plan for an owner answer at
    /// round 0 with no round ever recorded. No round means no findings, so the list
    /// is empty.
    pub fn owner_fold_unresolved_cluster_ids(
        &self,
        ports: &dyn CampaignPorts,
        campaign: &CampaignRecord,
        decision_round: i64,
        document: &SpecDocument,
    ) -> Result<Vec<String>, ManagerOpError> {
        let Some(round) = ports
            .store()
            .list_spec_rounds(&campaign.campaign_id)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .find(|round| round.round == decision_round)
        else {
            return Ok(Vec::new());
        };
        let findings =
            serde_json::from_str::<Vec<SpecFinding>>(&round.findings_json).map_err(|error| {
                ManagerOpError::corrupt(format!(
                    "spec findings for owner-loop round {decision_round}: {error}"
                ))
            })?;
        let known = spec_section_names(document);
        Ok(
            cluster_blocking_findings(&findings, known.iter().map(String::as_str))
                .iter()
                .enumerate()
                .map(|(index, _)| format!("cluster-{}", index + 1))
                .collect(),
        )
    }

    pub fn create_spec_fold_budget_successor(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        predecessor: &LlmAttemptRecord,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        let frozen_payload = ports
            .store()
            .get_llm_attempt_payload(&predecessor.attempt_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::corrupt(format!(
                    "frozen payload is missing for attempt {}",
                    predecessor.attempt_id
                ))
            })?;
        let mut payload: Value = serde_json::from_str(&frozen_payload)
            .map_err(|error| ManagerOpError::corrupt(format!("frozen payload: {error}")))?;
        let prior_prompt = payload
            .get("prompt")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let refusal = predecessor
            .error_json
            .as_deref()
            .unwrap_or("fold exceeded its byte budget");
        payload["prompt"] = json!(format!(
            "{prior_prompt}\n\nFOLD OVER BUDGET\n{refusal}\nEmit consolidated complete replacement bodies and return the complete skeleton reply once."
        ));
        self.create_consult_successor_with_payload(
            ports,
            consult,
            predecessor,
            &payload.to_string(),
            None,
        )
    }
}

pub fn is_spec_owner_loop_ask(ask: &AskRequest, consult_id: &str, decision_round: i64) -> bool {
    ask.owner_instance_id.as_deref() == Some("broca")
        && ask.asker_session_id == consult_id
        && ask.task_id.as_deref() == Some(consult_id)
        && (ask.request_id == format!("owner-loop-{consult_id}-r{decision_round}")
            || ask.request_id == format!("owner-loop-{consult_id}-mint-r{decision_round}"))
}

#[derive(Debug, Clone)]
pub struct OwnerLoopAssessmentContext {
    pub assessment: ConvergenceAssessment,
    pub ledger: RoundLedger,
    /// The sections that this round's merge rewrote and the fold refused, with the
    /// refused text. The assessment can speak of a text the owner doesn't have.
    pub refused_revisions: BTreeMap<String, String>,
}

/// The part of the owner's report that shows the refused texts, or nothing.
fn render_refused_revisions(refused: &BTreeMap<String, String>) -> String {
    if refused.is_empty() {
        return String::new();
    }
    let texts = refused
        .iter()
        .map(|(section, text)| format!("### {section}\n\n{}", text.trim()))
        .collect::<Vec<_>>()
        .join("\n\n");
    format!(
        "## Revisions that were not taken\n\nThe merge rewrote these sections, but the folded document below keeps the accepted text: no blocking finding of this round names them, or the new text leaves out much of the accepted one. The assessment above can speak of the new text. To take one, answer with guidance that names the section.\n\n{texts}\n\n"
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnerLoopBoundaryAction {
    Continue,
    FoldAndMint,
    Escalate {
        trigger: Option<String>,
        unexpired_grant_through: Option<i64>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerContinueGrant {
    pub decision: String,
    pub rounds: u32,
    pub through_round: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnerLoopAnswer {
    Continue(u32),
    FoldAndMint,
    MintOverCeiling,
    SplitCampaign,
    RefireWithConsolidatingRulings,
    Park,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerLoopParkDrive {
    NotParked,
    Waiting,
    Resume,
    Advanced,
}

pub fn owner_loop_finding_id(index: usize) -> String {
    format!("finding-{}", index + 1)
}

pub fn spec_member_slot(member_key: &str) -> &str {
    member_key
        .split_once(':')
        .map_or(member_key, |(slot, _)| slot)
}

pub fn spec_member_finding_id(member_key: &str, index: usize) -> String {
    format!("{}#{}", spec_member_slot(member_key), index + 1)
}

pub fn owner_loop_round_ledger(
    findings: &[SpecFinding],
    known_sections: &[String],
    chair_supply: &[String],
    trajectory: Vec<u32>,
) -> RoundLedger {
    let clusters = cluster_blocking_findings(findings, known_sections.iter().map(String::as_str));
    let round_findings = findings
        .iter()
        .enumerate()
        .map(|(index, finding)| {
            let id = owner_loop_finding_id(index);
            let blocking_cluster_id = clusters
                .iter()
                .position(|cluster| cluster.member_indexes.contains(&index))
                .map(|cluster| format!("cluster-{}", cluster + 1));
            // The ledger is the authority on what is chair-supplied, so its marks
            // must not echo the model's citations unchecked. The prompt contract
            // limits chair_supply to BLOCKING findings; the ledger enforces that by
            // refusing the mark for a non-blocking citation, and the validator then
            // re-asks the citation instead of trusting it.
            RoundFinding {
                chair_supply: finding.blocking
                    && chair_supply.iter().any(|candidate| candidate == &id),
                id,
                blocking_cluster_id,
            }
        })
        .collect();
    RoundLedger {
        distinct_blocking_cluster_counts: trajectory,
        findings: round_findings,
    }
}

pub fn parse_owner_loop_assessment_shape(
    raw: Option<&Value>,
) -> Result<ConvergenceAssessment, String> {
    let raw = raw.ok_or_else(|| "convergence_assessment is required".to_string())?;
    let assessment: ConvergenceAssessment = serde_json::from_value(raw.clone())
        .map_err(|error| format!("convergence_assessment is malformed: {error}"))?;
    if assessment.read.trim().is_empty() || assessment.read.contains("\n\n") {
        return Err("convergence_assessment read must be one non-empty paragraph".to_string());
    }
    Ok(assessment)
}

/// The blocking findings that only another review can close, by the ids that
/// the round's report shows.
fn open_blocker_ids(ledger: &RoundLedger, stamped_ids: &[Option<String>]) -> Vec<String> {
    let supplied = ledger
        .findings
        .iter()
        .filter(|finding| finding.chair_supply)
        .filter_map(|finding| finding.blocking_cluster_id.as_deref())
        .collect::<BTreeSet<_>>();
    ledger
        .findings
        .iter()
        .enumerate()
        .filter(|(_, finding)| {
            finding
                .blocking_cluster_id
                .as_deref()
                .is_some_and(|cluster| !supplied.contains(cluster))
        })
        .map(|(index, finding)| {
            stamped_ids
                .get(index)
                .cloned()
                .flatten()
                .unwrap_or_else(|| finding.id.clone())
        })
        .collect()
}

pub fn parse_owner_loop_assessment(
    raw: Option<&Value>,
    trajectory_prefix: &[u32],
    findings: &[SpecFinding],
    stamped_ids: &[Option<String>],
    known_sections: &[String],
) -> Result<OwnerLoopAssessmentContext, String> {
    // The same shape check runs earlier, before the merge reply is accepted,
    // so a shape miss gets one repair turn in the same session. Validation
    // below also checks the assessment's claims against the round ledger.
    let mut assessment = parse_owner_loop_assessment_shape(raw)?;
    let current_count =
        cluster_blocking_findings(findings, known_sections.iter().map(String::as_str)).len() as u32;
    let mut trajectory = trajectory_prefix.to_vec();
    trajectory.push(current_count);
    if let Some(cited) = assessment.chair_supply.as_deref() {
        assessment.chair_supply = Some(canonical_chair_supply_ids(findings, stamped_ids, cited));
    }
    let ledger = owner_loop_round_ledger(
        findings,
        known_sections,
        assessment.chair_supply.as_deref().unwrap_or_default(),
        trajectory.clone(),
    );
    // The ledger carries the authoritative trajectory; validation cross-checks the
    // model's emitted claim against it (reask names the first divergent index).
    // Only once the claim survives does the authority replace it, so everything
    // recorded downstream carries the ledger's history, never the model's copy.
    let mut validation = validate_assessment(&assessment, &ledger);
    if let AssessmentValidation::Downgrade(reason) = &validation {
        // The fold is kept; only the verdict word was wrong. One more round
        // carries the open blocker, and the read names the downgrade so the
        // decision ledger and the chair see it was the module's, not the model's.
        assessment.verdict = Verdict::Continue;
        assessment.continue_rounds = Some(assessment.continue_rounds.unwrap_or(0).max(1));
        let open = open_blocker_ids(&ledger, stamped_ids);
        assessment.read.push_str(&format!(
            " [module downgrade {reason}: FOLD_AND_MINT became CONTINUE. This round raised blocking findings ({}). The folded text may answer them, but no review has read that text yet, so it needs one more round before anything is built. When the campaign has no round left, its owner decides about that round.]",
            open.join(", ")
        ));
        validation = validate_assessment(&assessment, &ledger);
    }
    match validation {
        AssessmentValidation::Accept | AssessmentValidation::Override(_) => {
            assessment.trajectory = trajectory;
            Ok(OwnerLoopAssessmentContext {
                assessment,
                ledger,
                refused_revisions: BTreeMap::new(),
            })
        }
        AssessmentValidation::Reask(reason) => Err(format!(
            "{reason}; {}",
            stamped_finding_ids_summary(stamped_ids)
        )),
        AssessmentValidation::Downgrade(reason) => {
            Err(format!("downgrade {reason} did not settle the verdict"))
        }
    }
}

/// Rounds spent against the campaign's cap, read at the round boundary. `None`
/// means the caller has no campaign row in hand (unit tests of the verdict
/// arms); the cap then does not participate.
#[derive(Debug, Clone, Copy)]
pub struct SpecRoundCap {
    pub rounds_used: i64,
    pub cap: i64,
}

impl SpecRoundCap {
    fn reached(self) -> bool {
        self.rounds_used >= self.cap
    }
}

/// The owner-loop trigger for a fold that would have minted although no gather
/// attempt succeeded.
pub const GATHER_NONE_SUCCEEDED_TRIGGER: &str = "gather_none_succeeded";

/// Turn an automatic FOLD_AND_MINT into an owner-loop escalation when the
/// campaign's gather produced nothing. When every gather attempt fails the
/// consult falls back (`gatherer_failed` on its row) and the panel reviews the
/// frozen include files alone; minting and dispatching slices from such a review
/// without anyone deciding to would hide that the repository was never read.
/// Every other action passes through: Continue spends no mint, and an escalation
/// already asks the owner.
pub fn hold_fold_without_gather(
    action: OwnerLoopBoundaryAction,
    gatherer_failed: bool,
) -> OwnerLoopBoundaryAction {
    match action {
        OwnerLoopBoundaryAction::FoldAndMint if gatherer_failed => {
            OwnerLoopBoundaryAction::Escalate {
                trigger: Some(GATHER_NONE_SUCCEEDED_TRIGGER.to_string()),
                unexpired_grant_through: None,
            }
        }
        action => action,
    }
}

pub const MINT_OWNER_DECISION_TRIGGER: &str = "mint_owner_decision_required";

fn owner_loop_report_filename(round: i64, review: bool) -> String {
    let leg = if review { "-review" } else { "" };
    format!("owner-loop-round-{round}{leg}.md")
}

fn owner_loop_report_file_round(filename: &str) -> Option<(i64, bool)> {
    let name = filename
        .strip_prefix("owner-loop-round-")?
        .strip_suffix(".md")?;
    let (number, review) = name
        .strip_suffix("-review")
        .map_or((name, false), |n| (n, true));
    Some((number.parse().ok()?, review))
}

pub fn owner_loop_fold_sections_path(report: &Path) -> PathBuf {
    let stem = report.file_stem().unwrap_or_default().to_string_lossy();
    report.with_file_name(format!("{stem}-fold-sections.md"))
}

/// List the most recent owner decision's reports, including the zero-round
/// candidate if it shares a round number with a subsequent review.
pub fn latest_owner_loop_reports(directory: &Path) -> Vec<PathBuf> {
    let mut reports = std::fs::read_dir(directory)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_file())
        .filter_map(|entry| {
            let (round, review) = owner_loop_report_file_round(entry.file_name().to_str()?)?;
            Some(((round, review), entry.path()))
        })
        .collect::<Vec<_>>();
    reports.sort_by_key(|(key, _)| std::cmp::Reverse(*key));
    let latest = reports.first().map(|((round, _), _)| *round);
    reports
        .into_iter()
        .take_while(|((round, _), _)| Some(*round) == latest)
        .map(|(_, path)| path)
        .collect()
}

pub fn spec_owner_loop_ask_id(snapshot: &ConsultSnapshot, round: i64) -> String {
    // A zero-round candidate's approval is not round zero's approval. Distinct
    // identities keep a "continue" answer from releasing the first real review
    // round's later mint ask without a fresh decision.
    let late_candidate = matches!(
        snapshot.consult.phase,
        LifecyclePhase::Synthesize | LifecyclePhase::MintPending | LifecyclePhase::Mint
    ) || (snapshot.consult.phase != LifecyclePhase::Merge
        && snapshot.synthesis_result.is_some());
    owner_loop_ask_id(&snapshot.consult, round, late_candidate)
}

fn owner_loop_ask_id(consult: &ConsultRecord, round: i64, late_candidate: bool) -> String {
    let leg = if late_candidate { "-mint" } else { "" };
    format!("owner-loop-{}{leg}-r{round}", consult.consult_id)
}

pub fn spec_owner_answer_is_park(ask: &prefrontal_core::ask::types::AskRequest) -> bool {
    ask.answer.as_deref().is_some_and(|answer| {
        matches!(
            resolve_owner_loop_ask_answer(
                owner_loop_ask_kind_from_context(ask.context.as_deref()),
                &ask.asker_session_id,
                1,
                answer,
            ),
            Ok(OwnerLoopAnswer::Park)
        )
    })
}

fn owner_loop_veto_deadline(ask: &AskRequest) -> Option<i64> {
    let policy = ask.silence_policy.as_ref()?;
    (policy.mode == SilencePolicyMode::VetoWindow)
        .then_some(policy.wait_until)
        .flatten()
}

pub(super) fn owner_available_ms(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    ask: &AskRequest,
    since: i64,
    now: i64,
) -> Result<i64, ManagerOpError> {
    use prefrontal_core_store::agent_registry::ResolveSessionAgent;
    let head = match ask.parent_session_id.as_deref() {
        Some(parent) => match store
            .resolve_live_agent_id_by_session_id(parent)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            ResolveSessionAgent::Live(head) => head,
            _ => String::new(),
        },
        None => String::new(),
    };
    store
        .head_available_between(&head, since, now)
        .map_err(|error| ManagerOpError::store(error.to_string()))
}

fn render_owner_loop_veto_notice(campaign_id: &str) -> String {
    format!(
        "Your answer arrived after the veto window closed and was not saved. When the window closed with no answer, the default applied: the campaign stays parked. To continue, refire it with your rulings: {}",
        render_spec_refire_command(campaign_id)
    )
}

/// Explain a refused answer when this owner-loop ask had already applied its default.
pub fn owner_loop_veto_notice(ask: &AskRequest, answered_at: Option<i64>) -> Option<String> {
    let (source, round) = ask
        .request_id
        .strip_prefix("owner-loop-")?
        .rsplit_once("-r")?;
    let campaign_id = &ask.asker_session_id;
    if (source != campaign_id && source.strip_suffix("-mint") != Some(campaign_id.as_str()))
        || round.parse::<i64>().is_err()
    {
        return None;
    }
    owner_loop_veto_deadline(ask)?;
    match answered_at {
        None if ask.auto_proceeded_at.is_some() => Some(render_owner_loop_veto_notice(campaign_id)),
        _ => None,
    }
}

/// Whether this decision is the owner's own yes, given in `round`, to minting the plan
/// `plan_digest` names. An answer that names no plan approves none: its question said
/// that there was none, or it was recorded before answers named their plan.
pub fn explicit_spec_owner_mint_answer(
    decision: &SpecDecisionRecord,
    round: i64,
    plan_digest: &str,
) -> bool {
    decision.round_index == round
        && decision.kind == SpecDecisionKind::OwnerAnswer
        && decision.actor == "campaign_owner"
        && decision.trigger.is_none()
        && decision.verdict == Some(SpecDecisionVerdict::FoldAndMint)
        && serde_json::from_str::<Value>(&decision.payload_text)
            .ok()
            .is_some_and(|payload| {
                matches!(
                    payload["decision"].as_str(),
                    Some("fold_and_mint" | "mint_over_ceiling")
                ) && payload[OWNER_PLAN_DIGEST_KEY].as_str() == Some(plan_digest)
            })
}

pub fn parse_spec_mint_policy(value: &str) -> Result<SpecMintPolicy, String> {
    match value {
        "auto" => Ok(SpecMintPolicy::Auto),
        "owner" => Ok(SpecMintPolicy::Owner),
        other => Err(format!("mint must be auto or owner, got {other:?}")),
    }
}

pub fn hold_fold_for_owner(
    action: OwnerLoopBoundaryAction,
    mint: SpecMintPolicy,
) -> OwnerLoopBoundaryAction {
    if mint == SpecMintPolicy::Owner && action == OwnerLoopBoundaryAction::FoldAndMint {
        OwnerLoopBoundaryAction::Escalate {
            trigger: Some(MINT_OWNER_DECISION_TRIGGER.to_string()),
            unexpired_grant_through: None,
        }
    } else {
        action
    }
}

pub fn owner_loop_boundary_action(
    context: &OwnerLoopAssessmentContext,
    current_round: i64,
    grant: Option<&OwnerContinueGrant>,
    forced_trigger: Option<&str>,
    round_cap: Option<SpecRoundCap>,
) -> OwnerLoopBoundaryAction {
    let unexpired_grant_through = grant
        .filter(|grant| current_round < grant.through_round)
        .map(|grant| grant.through_round);
    if let Some(trigger) = forced_trigger {
        return OwnerLoopBoundaryAction::Escalate {
            trigger: Some(trigger.to_string()),
            unexpired_grant_through,
        };
    }
    if context.assessment.verdict == Verdict::Escalate {
        return OwnerLoopBoundaryAction::Escalate {
            trigger: None,
            unexpired_grant_through,
        };
    }
    if let AssessmentValidation::Override(trigger) =
        validate_assessment(&context.assessment, &context.ledger)
    {
        return OwnerLoopBoundaryAction::Escalate {
            trigger: Some(trigger),
            unexpired_grant_through,
        };
    }
    if let Some(trigger) = mechanical_trigger(&context.assessment, &context.ledger) {
        if trigger != MechanicalTrigger::AssessmentVerdict {
            return OwnerLoopBoundaryAction::Escalate {
                trigger: Some(trigger.name().to_string()),
                unexpired_grant_through,
            };
        }
    }
    match context.assessment.verdict {
        Verdict::Continue if grant.is_some_and(|grant| current_round >= grant.through_round) => {
            OwnerLoopBoundaryAction::Escalate {
                trigger: Some(OWNER_CONTINUE_GRANT_EXHAUSTED.to_string()),
                unexpired_grant_through: None,
            }
        }
        Verdict::Continue
            if unexpired_grant_through.is_none() && round_cap.is_some_and(|cap| cap.reached()) =>
        {
            OwnerLoopBoundaryAction::Escalate {
                trigger: Some(SPEC_ROUND_CAP_REACHED.to_string()),
                unexpired_grant_through: None,
            }
        }
        Verdict::Continue => OwnerLoopBoundaryAction::Continue,
        Verdict::FoldAndMint => OwnerLoopBoundaryAction::FoldAndMint,
        Verdict::Escalate => unreachable!("handled above"),
    }
}

/// What a yes to the fold does when the round's plan can't start work as it stands. The
/// plan goes through the check that the step before mint runs, so the question promises
/// a repair exactly when that step asks for one. `None` for a usable plan, and for a
/// campaign that ends with its review.
fn unusable_plan_note(
    ports: &dyn CampaignPorts,
    snapshot: &ConsultSnapshot,
    campaign: &CampaignRecord,
    document: &SpecDocument,
    plan: Option<&SpecSlicePlan>,
) -> Result<Option<String>, ManagerOpError> {
    let marker = ports
        .store()
        .get_spec_validation(&snapshot.consult.consult_id)
        .map_err(ManagerOpError::store)?;
    let validation_only = match marker {
        Some(marker) => marker.validation_only,
        None => requested_plan(snapshot)
            .ok()
            .and_then(|plan| plan.spec)
            .is_some_and(|spec| spec.validation_only),
    };
    if validation_only {
        return Ok(None);
    }
    let what = match plan {
        None => "This round has no slice plan. \"fold and mint as-is\" asks the merge model for one first".to_string(),
        Some(plan) => {
            let append_only_files = prefrontal_core::campaign::spec::validated_append_only_files(
                &document.append_only_files,
            )
            .map_err(ManagerOpError::invalid)?;
            let validation = validate_slice_plan_with_execution_and_append_only_files(
                plan,
                document.plan_caps(),
                spec_slice_plan_execution(campaign),
                &append_only_files,
            );
            if validation.valid {
                return Ok(None);
            }
            format!(
                "The slice plan of this round can't start work: {}. \"fold and mint as-is\" keeps the fold, but asks the merge model for a corrected plan first",
                validation.rejection_finding()
            )
        }
    };
    let then = match document.mint {
        SpecMintPolicy::Owner => "you decide on that plan before its slices start",
        SpecMintPolicy::Auto => {
            "if it passes the checks, its slices start without another question"
        }
    };
    Ok(Some(format!("{what}; {then}.")))
}

/// The two owner-loop asks a parked spec campaign can wait on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerLoopAskKind {
    /// Round-boundary convergence decision: continue, fold and mint, or park.
    Convergence,
    /// The fold stayed over budget: mint over the ceiling, split, or refire with rulings.
    FoldBudget,
}

pub const FOLD_BUDGET_ASK_CONTEXT_PREFIX: &str = "Spec fold budget";

/// One offered option of an owner-loop ask and the decision it stands for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerLoopAskOption {
    pub label: String,
    pub answer: OwnerLoopAnswer,
}

/// The single option table for each owner-loop ask kind. The recorded ask's option
/// labels, the numbered list in its question, and the answer parser all read this
/// table, so an answer equal to any offered label (or its 1-based digit) always parses.
pub fn owner_loop_ask_options(
    kind: OwnerLoopAskKind,
    campaign_id: &str,
    offered_rounds: u32,
) -> Vec<OwnerLoopAskOption> {
    let option = |label: String, answer| OwnerLoopAskOption { label, answer };
    match kind {
        OwnerLoopAskKind::Convergence => {
            let offered_rounds = offered_rounds.max(1);
            vec![
                option(
                    format!("continue {offered_rounds} more rounds"),
                    OwnerLoopAnswer::Continue(offered_rounds),
                ),
                option("fold and mint as-is".to_string(), OwnerLoopAnswer::FoldAndMint),
                option(
                    format!(
                        "{OWNER_LOOP_PARK_LABEL} (parks until YOU fire: {} - rulings in your answer auto-import; optional rounds in prompt front matter)",
                        render_spec_refire_command(campaign_id)
                    ),
                    OwnerLoopAnswer::Park,
                ),
            ]
        }
        OwnerLoopAskKind::FoldBudget => vec![
            option(
                "mint over ceiling".to_string(),
                OwnerLoopAnswer::MintOverCeiling,
            ),
            option(
                "split the campaign".to_string(),
                OwnerLoopAnswer::SplitCampaign,
            ),
            option(
                "refire with consolidating rulings".to_string(),
                OwnerLoopAnswer::RefireWithConsolidatingRulings,
            ),
        ],
    }
}

pub fn owner_loop_ask_kind_from_context(context: Option<&str>) -> OwnerLoopAskKind {
    if context.is_some_and(|context| context.starts_with(FOLD_BUDGET_ASK_CONTEXT_PREFIX)) {
        OwnerLoopAskKind::FoldBudget
    } else {
        OwnerLoopAskKind::Convergence
    }
}

/// Lists an ask's own options for a refusal, so the owner is only ever told to pick
/// something the ask actually offered.
pub fn owner_loop_offered_labels(options: &[OwnerLoopAskOption]) -> String {
    options
        .iter()
        .enumerate()
        .map(|(index, option)| format!("{}. {:?}", index + 1, option.label))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Resolve an owner's answer against only the choices offered by its numbered menu.
pub fn resolve_owner_loop_ask_answer(
    kind: OwnerLoopAskKind,
    campaign_id: &str,
    offered_rounds: u32,
    raw_answer: &str,
) -> Result<OwnerLoopAnswer, String> {
    let options = owner_loop_ask_options(kind, campaign_id, offered_rounds);
    match_owner_option(raw_answer, &options, |option| &option.label, true)
        .map(|(option, _)| option.answer.clone())
        .ok_or_else(|| format!(
            "answer {raw_answer:?} does not start with one of this ask's options; reply with one of: {}",
            owner_loop_offered_labels(&options),
        ))
}

/// Whether an owner answer runs more rounds, so a later merge exists to apply
/// guidance written with it.
pub fn owner_loop_answer_continues_rounds(answer: &OwnerLoopAnswer) -> bool {
    matches!(answer, OwnerLoopAnswer::Continue(_))
}

/// Words that only restate an owner-loop decision ("continue for two more
/// rounds please"). An answer made of nothing else carries no guidance.
pub const OWNER_LOOP_DECISION_ONLY_WORDS: &[&str] = &[
    "a",
    "ahead",
    "and",
    "another",
    "as",
    "as-is",
    "campaign",
    "ceiling",
    "chair",
    "consolidating",
    "continue",
    "five",
    "fold",
    "for",
    "four",
    "go",
    "is",
    "it",
    "mint",
    "more",
    "ok",
    "okay",
    "one",
    "over",
    "park",
    "please",
    "refire",
    "round",
    "rounds",
    "rulings",
    "split",
    "thank",
    "thanks",
    "the",
    "three",
    "two",
    "with",
    "yes",
    "you",
];

fn trim_owner_option_suffix(mut text: &str) -> &str {
    loop {
        text = text.trim_start();
        // A ruling can start with a front-matter fence, Markdown fence or list.
        // Strip separators between the label and the ruling, not its markup.
        if ["---\n", "---\r\n", "```", "- ", "* "]
            .iter()
            .any(|marker| text.starts_with(marker))
        {
            return text;
        }
        let Some(separator) = text
            .chars()
            .next()
            .filter(|c| ".,;:!?)]}`\"'‘’“”*-–—".contains(*c))
        else {
            return text;
        };
        text = &text[separator.len_utf8()..];
    }
}

/// The owner's own words beyond the option an answer selects: the text after a
/// leading menu entry. Older recorded decisions can lack a label; preserve their
/// guidance without importing decision-only prose into the next fold.
pub fn owner_loop_answer_guidance(
    raw_answer: &str,
    options: &[OwnerLoopAskOption],
) -> Option<String> {
    if let Some((_, rest)) = match_owner_option(raw_answer, options, |option| &option.label, true) {
        let rest = trim_owner_option_suffix(rest).trim_end();
        return (!rest.is_empty()
            && !["thanks", "thank you", "please"].iter().any(|courtesy| {
                strip_owner_loop_label_prefix(rest, courtesy)
                    .is_some_and(|tail| trim_owner_option_suffix(tail).is_empty())
            }))
        .then(|| rest.to_string());
    }
    // Older answers could put the label after an undelimited menu number. An
    // already recorded decision keeps its original guidance, not the label.
    let legacy_suffix = || {
        let first = owner_answer_words(raw_answer).next()?;
        let index = first.as_str().parse::<usize>().ok()?.checked_sub(1)?;
        owner_option_suffix(&raw_answer[first.end()..], &options.get(index)?.label)
    };
    let rest = legacy_suffix()
        .or_else(|| {
            ["keep parked", OWNER_LOOP_PARK_LABEL]
                .iter()
                .find_map(|label| strip_owner_loop_label_prefix(raw_answer, label))
        })
        .unwrap_or(raw_answer);
    let rest = trim_owner_option_suffix(rest).trim_end();
    let decision_only = owner_answer_words(rest).all(|word| {
        let word = word.as_str();
        word.bytes().all(|byte| byte.is_ascii_digit())
            || OWNER_LOOP_DECISION_ONLY_WORDS.contains(&word.to_ascii_lowercase().as_str())
    });
    (!decision_only).then(|| rest.to_string())
}

#[derive(Debug, PartialEq, Eq)]
pub enum SpecRecoveryAnswer<'a> {
    Record,
    Refire {
        rulings: &'a str,
        mode: SpecRefireMode,
        roster: Option<Vec<&'a str>>,
    },
    Reask(String),
}

/// Recovery asks either record the choice, refire with its rulings, or stay open
/// and ask the owner again. Only asks that invite inline rulings use the whole
/// answer that way when it starts with no option.
pub fn spec_recovery_answer<'a>(
    ask: &AskRequest,
    answer: &'a str,
) -> Option<SpecRecoveryAnswer<'a>> {
    use SpecRefireParkAsk::*;
    let kind = spec_recovery_kind(ask);
    if kind.is_none() && !ask.request_id.starts_with("owner-loop-wall-") {
        return None;
    }
    if kind.is_none()
        && ask
            .options
            .iter()
            .flatten()
            .any(|option| option.label == "refire with roster X")
    {
        let suffix = strip_owner_loop_label_prefix(answer, "refire with roster X")
            .filter(|suffix| {
                suffix.is_empty()
                    || suffix.starts_with(|c: char| c.is_whitespace() || ":.;!?".contains(c))
            })
            .or_else(|| {
                let suffix = strip_owner_loop_label_prefix(answer, "refire with roster")?;
                // A model name needs a separator from the option, not a prefix match.
                (!suffix.starts_with(|c: char| c.is_alphanumeric() || c == '_')).then_some(suffix)
            });
        if let Some(suffix) = suffix {
            return Some(match super::wall_roster::parse(suffix) {
                Some((roster, rulings)) => SpecRecoveryAnswer::Refire {
                    rulings,
                    mode: SpecRefireMode::Full,
                    roster: Some(roster),
                },
                None => SpecRecoveryAnswer::Reask(
                    "Name the replacement roster after the option, each model as provider/model or the model id after the slash, for example \"refire with roster anthropic/claude-opus-5-5, openai/gpt-6.2-sol\". The ask stays open until then.".to_string(),
                ),
            });
        }
    }
    if kind == Some(SeatingShortfall)
        || (kind == Some(FindingDetail) && recovery_answer_keeps_parked(FindingDetail, ask, answer))
    {
        // Seating explicitly keeps the park for other answers. Finding detail
        // offers "keep parked" in its question rather than as an AskOption.
        return Some(SpecRecoveryAnswer::Record);
    }
    let rejected_plan_needs_input = |label: &str| {
        matches!(
            label,
            "supply citation ruling and refire"
                | "supply fence/scope ruling and refire"
                | "add integration_ref and refire"
                | "supply split ruling and refire"
        )
    };
    let allows_inline = match kind {
        Some(FindingDetail | RulingApplication | IntegrationRef) => true,
        Some(SlicePlanRejected) => ask
            .options
            .iter()
            .flatten()
            .any(|option| rejected_plan_needs_input(&option.label)),
        _ => false,
    };
    let mode = match kind {
        Some(FindingDetail | MergeExhausted) | None => SpecRefireMode::Full,
        _ => SpecRefireMode::MintOnly,
    };
    let rulings = if let Some((label, suffix)) = picked_recovery_option(ask, kind, answer) {
        let needs_input = match (kind, label) {
            (Some(RulingApplication), "supply corrected rulings and refire")
            | (Some(IntegrationRef), "repair integration branch and refire") => true,
            (Some(SlicePlanRejected), label) if rejected_plan_needs_input(label) => true,
            (
                Some(MergeExhausted | SlicePlanAbsent | AggregatorCredit | RulingApplication),
                "refire",
            )
            | (Some(SlicePlanRejected), "refire to regenerate the slice plan") => false,
            _ => return Some(SpecRecoveryAnswer::Record),
        };
        // Punctuation on the option line can be a separator, but the next
        // nonblank line is ruling text (including quotes and Markdown markup).
        let rulings = suffix
            .split_once('\n')
            .filter(|(line, _)| trim_owner_option_suffix(line).is_empty())
            .map_or_else(
                || trim_owner_option_suffix(suffix),
                |(_, rest)| {
                    let blank_prefix = rest
                        .split_inclusive('\n')
                        .take_while(|line| line.trim().is_empty())
                        .map(str::len)
                        .sum::<usize>();
                    &rest[blank_prefix..]
                },
            );
        if needs_input && owner_answer_words(rulings).next().is_none() {
            let message = "The corrected rulings are missing, so no answer was recorded. Write them after the option, in the same prompt.";
            return Some(SpecRecoveryAnswer::Reask(message.to_string()));
        }
        if rulings.trim().is_empty() {
            ""
        } else {
            rulings
        }
    } else if allows_inline {
        answer
    } else {
        let offered = ask
            .options
            .iter()
            .flatten()
            .map(|option| option.label.as_str())
            .collect::<Vec<_>>()
            .join("; ");
        return Some(SpecRecoveryAnswer::Reask(format!(
            "This answer doesn't start with one of the ask's options, so nothing was decided. Start your answer with one of: {offered}. The ask stays open."
        )));
    };
    Some(SpecRecoveryAnswer::Refire {
        rulings,
        mode,
        roster: None,
    })
}

pub struct SpecOwnerMintWait {
    pub phase: &'static str,
    pub line: String,
}

/// Project the persisted answer before recovery consumes it, then the durable
/// owner decision until graph mint commits. Neither boundary depends on how
/// soon the recovery driver gets another turn.
pub fn spec_owner_mint_wait(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
) -> Result<Option<SpecOwnerMintWait>, String> {
    let campaign = store
        .spec_status_campaign(campaign_id)
        .map_err(|error| error.to_string())?;
    spec_owner_mint_wait_for_campaign(store, campaign_id, campaign.as_ref())
}

pub(super) fn spec_owner_mint_wait_for_campaign(
    store: &AlfonsoCoreStore,
    campaign_id: &str,
    campaign: Option<&SpecStatusCampaign>,
) -> Result<Option<SpecOwnerMintWait>, String> {
    let Some(campaign) = campaign else {
        return Ok(None);
    };
    if !matches!(
        campaign.phase,
        CampaignPhase::Fanout
            | CampaignPhase::Synthesize
            | CampaignPhase::MintPending
            | CampaignPhase::Mint
            | CampaignPhase::Failed
    ) {
        return Ok(None);
    }
    let decisions = store.list_spec_decisions(campaign_id)?;
    let own_answer = decisions
        .iter()
        .filter(|decision| {
            decision.kind == SpecDecisionKind::OwnerAnswer
                && !decision.trigger.as_deref().is_some_and(|trigger| {
                    trigger.starts_with("refire_from:")
                        || trigger.starts_with("mint_only_refire_from:")
                })
        })
        .max_by_key(|decision| (decision.created_at_ms, decision.round_index, decision.seq));
    let mut pending = store.spec_owner_mint_pending_for_status(campaign_id, campaign)?;
    if campaign.is_escalation_parked() && !pending {
        let round = campaign.round_cursor.saturating_sub(1).max(0);
        for ask_id in [
            format!("owner-loop-{campaign_id}-r{round}"),
            format!("owner-loop-{campaign_id}-mint-r{round}"),
        ] {
            let Some(ask) = AskStore::get(store, &ask_id)
                .map_err(|error| error.to_string())?
                .filter(|ask| {
                    ask.canceled_at.is_none()
                        && ask.consumed_at.is_none()
                        && ask.auto_proceeded_at.is_none()
                })
            else {
                continue;
            };
            let Some(answer) = ask.answer.as_deref() else {
                continue;
            };
            let offered = decisions
                .iter()
                .rev()
                .find(|decision| {
                    decision.round_index == round && decision.kind == SpecDecisionKind::Assessment
                })
                .and_then(|decision| {
                    serde_json::from_str::<ConvergenceAssessment>(&decision.payload_text).ok()
                })
                .and_then(|assessment| assessment.continue_rounds)
                .unwrap_or(1);
            pending = matches!(
                resolve_owner_loop_ask_answer(
                    owner_loop_ask_kind_from_context(ask.context.as_deref()),
                    campaign_id,
                    offered,
                    answer
                ),
                Ok(OwnerLoopAnswer::FoldAndMint | OwnerLoopAnswer::MintOverCeiling)
            );
            if pending {
                break;
            }
        }
    }
    if pending {
        return Ok(Some(SpecOwnerMintWait {
            phase: "minting",
            line:
                "Minting: the owner chose to mint the current fold; slices appear when it finishes."
                    .to_string(),
        }));
    }
    if own_answer.is_none_or(|answer| answer.verdict != Some(SpecDecisionVerdict::FoldAndMint))
        || !store
            .list_campaign_items(campaign_id)
            .map_err(|error| error.to_string())?
            .is_empty()
    {
        return Ok(None);
    }
    if campaign.phase == CampaignPhase::Failed {
        return Ok(Some(SpecOwnerMintWait {
            phase: "failed",
            line: format!("Mint failed: {}. Fix the reported problem, then refire with work(action=\"spec\", id=\"{campaign_id}\").", campaign.terminal_outcome.as_deref().unwrap_or("see the campaign failure details")),
        }));
    }
    if let Some(ask) = store.spec_mint_recovery_ask(campaign_id, campaign.phase)? {
        return Ok(Some(SpecOwnerMintWait {
            phase: "mint_failed",
            line: format!(
                "Mint refused: {} Resolve recovery ask {} before retrying.",
                ask.question, ask.request_id
            ),
        }));
    }
    Ok(None)
}

/// What `work(action="prompt", id=...)` should tell the owner about an answer to a
/// round-end owner-loop ask: one sentence, appended to the acceptance reply,
/// saying what happens to any text beyond the chosen option. No answer is
/// refused here; an answer that names no option is re-asked by the campaign as
/// before. `None` means the ask is not an owner-loop ask.
pub fn owner_loop_answer_outcome(
    store: &AlfonsoCoreStore,
    request_id: &str,
    answer: &str,
) -> Option<String> {
    let (_, decision_round) = request_id
        .strip_prefix("owner-loop-")?
        .rsplit_once("-r")
        .and_then(|(campaign_id, round)| Some((campaign_id, round.parse::<i64>().ok()?)))?;
    let ask = AskStore::get(store, request_id).ok().flatten()?;
    let campaign_id = ask.asker_session_id.as_str();
    let kind = owner_loop_ask_kind_from_context(ask.context.as_deref());
    let decisions = store.list_spec_decisions(campaign_id).unwrap_or_default();
    let offered = decisions
        .iter()
        .rev()
        .find(|decision| {
            decision.round_index == decision_round && decision.kind == SpecDecisionKind::Assessment
        })
        .and_then(|decision| {
            serde_json::from_str::<ConvergenceAssessment>(&decision.payload_text).ok()
        })
        .and_then(|assessment| assessment.continue_rounds)
        .unwrap_or(1);
    let options = owner_loop_ask_options(kind, campaign_id, offered);
    let answer_kind = match resolve_owner_loop_ask_answer(kind, campaign_id, offered, answer) {
        Ok(answer_kind) => answer_kind,
        Err(reason) => {
            return Some(format!(
                "The campaign cannot act on this answer and will re-ask; none of its text is recorded: {reason}"
            ))
        }
    };
    let guidance = owner_loop_answer_guidance(answer, &options);
    Some(match (answer_kind, guidance) {
        (OwnerLoopAnswer::Continue(rounds), Some(guidance)) => {
            let applied_round = decision_round + 1;
            let known_sections = store
                .get_campaign(campaign_id)
                .ok()
                .flatten()
                .map(|campaign| spec_document_section_names(&campaign))
                .unwrap_or_else(|| Ok(Vec::new()));
            let reach = match known_sections {
                // Which sections the ruling reopens cannot be told from an unreadable
                // document; saying it names none would be wrong.
                Err(unreadable) => unreadable,
                Ok(known_sections) => {
                    let cited = normative_ruling_cited_sections(
                        &SpecNormativeRuling {
                            id: request_id.to_string(),
                            question: String::new(),
                            answer: guidance,
                            round_index: Some(decision_round),
                            recorded_at_ms: None,
                            cited_sections: None,
                        },
                        known_sections.iter().map(String::as_str),
                    );
                    if cited.is_empty() {
                        "It names no existing section of the fold, so the merge can fold it only into a new section or a section that round already reopens.".to_string()
                    } else {
                        format!(
                            "It reopens these fold sections for that merge: {}.",
                            cited.into_iter().collect::<Vec<_>>().join(", ")
                        )
                    }
                }
            };
            format!(
                "Continuing {rounds} more round(s). The text after the option is recorded as an owner ruling for round {applied_round}: that round's merge must fold it into the spec, and its report lists it as applied or with the reason it was not. {reach}"
            )
        }
        (OwnerLoopAnswer::Continue(rounds), None) => format!(
            "Continuing {rounds} more round(s). The answer has no text beyond the option, so no owner ruling is recorded."
        ),
        // Minting runs no further merge. Preserve the ruling for a later refire,
        // but do not imply it was applied to the fold being minted now.
        (OwnerLoopAnswer::FoldAndMint | OwnerLoopAnswer::MintOverCeiling, Some(guidance)) => format!(
            "Minting the current fold. Chair rulings recorded from this answer: {}. The answer is recorded; its text is not applied, because minting runs no further merge. To make it bind, park the campaign and refire with it as a ruling: {}.",
            recorded_chair_ruling_count(&guidance),
            render_spec_refire_command(campaign_id)
        ),
        (OwnerLoopAnswer::FoldAndMint | OwnerLoopAnswer::MintOverCeiling, None) => {
            "Minting the current fold. The answer has no text beyond the option, so no owner ruling is recorded.".to_string()
        }
        (OwnerLoopAnswer::Park | OwnerLoopAnswer::SplitCampaign | OwnerLoopAnswer::RefireWithConsolidatingRulings, Some(guidance)) => {
            format!(
                "{} The full answer text is kept with this owner answer and imported as chair rulings when you refire.",
                render_owner_loop_park_ack(campaign_id, recorded_chair_ruling_count(&guidance))
            )
        }
        (OwnerLoopAnswer::Park | OwnerLoopAnswer::SplitCampaign | OwnerLoopAnswer::RefireWithConsolidatingRulings, None) => format!(
            "{} The answer has no text beyond the option, so no owner ruling is recorded.",
            render_owner_loop_park_ack(campaign_id, 0)
        ),
    })
}

pub fn owner_loop_finding_title(finding: &SpecFinding) -> String {
    let title = finding.detail.lines().next().unwrap_or_default().trim();
    truncate_utf8_bytes(title, 120).to_string()
}

pub fn render_spec_refire_command(campaign_id: &str) -> String {
    format!(r#"work(action="spec", id="{campaign_id}")"#)
}

pub const SPEC_SUPERSESSION_CORRECTION_KEY: &str = "spec_supersession_correction";

pub fn spec_resume_reminder_source_from_payload(payload_json: &str) -> Option<String> {
    let payload: Value = serde_json::from_str(payload_json).ok()?;
    payload
        .get("parts")?
        .as_array()?
        .iter()
        .filter_map(|part| part.get("text").and_then(Value::as_str))
        .find_map(|text| {
            let rest = text.split_once("work(action=\"spec\", ")?.1;
            // Durable reminders from an older host still need their source
            // decoded so supersession can retire them instead of delivering stale advice.
            let source = rest
                .strip_prefix("id=\"")
                .or_else(|| rest.strip_prefix("refire=\""))?
                .split_once('"')?
                .0;
            source.starts_with("ct_").then(|| source.to_string())
        })
}

pub fn spec_resume_reminder_source(intent: &EffectIntent) -> Option<String> {
    spec_resume_reminder_source_from_payload(&intent.payload_json)
}

/// A stale instruction that becomes right by coincidence is worse than one that stays wrong:
/// it teaches the owner that following stale instructions works. State the authority change that
/// makes the source actionable again, rather than presenting the old instruction as vindicated.
pub fn render_spec_supersession_correction(
    source_id: &str,
    successor: Option<(&str, CampaignPhase, Option<&str>)>,
) -> String {
    match successor {
        Some((successor_id, CampaignPhase::Failed, reason)) => {
            let reason = reason.unwrap_or("failed");
            format!(
                "Successor {successor_id} has since failed ({reason}): the source {source_id} is authoritative again. {} assembles the same fold.",
                render_spec_refire_command(source_id)
            )
        }
        Some((successor_id, _, _)) => format!(
            "Campaign {source_id} reminder retracted: superseded by {successor_id}, no action needed."
        ),
        None => format!(
            "No successor was created because the refire was refused before mint: the source {source_id} remains authoritative. {} assembles the same fold.",
            render_spec_refire_command(source_id)
        ),
    }
}

pub fn spec_supersession_correction_intent(
    store: &AlfonsoCoreStore,
    source: &ConsultRecord,
    successor_id: &str,
    now: i64,
) -> Result<TerminalNotifyIntent, ManagerOpError> {
    let text = render_spec_supersession_correction(
        &source.consult_id,
        Some((successor_id, CampaignPhase::Gather, None)),
    );
    let mut payload = campaign_notify_payload(
        store,
        source,
        &source.consult_id,
        "superseded",
        "not_created",
        None,
        None,
        &text,
    )?;
    payload[SPEC_SUPERSESSION_CORRECTION_KEY] = json!({
        "source_id": source.consult_id,
        "successor_id": successor_id,
    });
    Ok(TerminalNotifyIntent {
        effect_id: format!(
            "notify-spec-supersession-{}-by-{successor_id}",
            source.consult_id
        ),
        target_session: source.caller_session.clone(),
        owner_provider: source.caller_provider_id.clone(),
        intent_epoch: 0,
        transport: Some(campaign_notify_transport(source).to_string()),
        payload_json: payload.to_string(),
        next_reconcile_at: now,
        reconcile_deadline: now.saturating_add(FINALIZE_RECONCILE_DEADLINE_MS),
    })
}

pub fn owner_loop_answer_has_caller_reply(answered_by: Option<&str>, caller: Option<&str>) -> bool {
    answered_by.is_some() && answered_by == caller
}

pub fn recorded_chair_ruling_count(answer: &str) -> usize {
    SpecChairRulingCounts::of_texts([
        super::refire::keyed_owner_ruling_text(answer.trim()).into_owned()
    ])
    .items
}

pub fn render_owner_loop_park_ack(campaign_id: &str, ruling_count: usize) -> String {
    format!(
        "Campaign {campaign_id} remains parked. Chair rulings recorded from this answer: {ruling_count}. Resumption is owner-fired: {} - rulings in your answer auto-import; optional rounds in prompt front matter.",
        render_spec_refire_command(campaign_id)
    )
}

pub fn render_owner_loop_escalation_wake(
    campaign_id: &str,
    round: i64,
    ask_id: &str,
    seating: Option<&SpecRoundSeatHonesty>,
) -> String {
    let seat_line = render_spec_round_seat_honesty(seating, false);
    let seat_line = (!seat_line.is_empty())
        .then(|| format!("\n{seat_line}"))
        .unwrap_or_default();
    format!(
        "Campaign {campaign_id} is escalation_parked after owner-loop round {round}.{seat_line}\nAnswer ask {ask_id}. Option 3 parks until YOU fire: {} - rulings in your answer auto-import; optional rounds in prompt front matter.",
        render_spec_refire_command(campaign_id)
    )
}

pub fn render_owner_loop_escalation_ask(
    campaign_id: &str,
    round: i64,
    context: &OwnerLoopAssessmentContext,
    findings: &[SpecFinding],
    trigger: Option<&str>,
    unexpired_grant_through: Option<i64>,
    report_path: &Path,
    seating: Option<&SpecRoundSeatHonesty>,
) -> String {
    let offered_rounds = context.assessment.continue_rounds.unwrap_or(1).max(1);
    let trajectory = context
        .assessment
        .trajectory
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join("-");
    let chair_supply_ids = context
        .assessment
        .chair_supply
        .as_deref()
        .unwrap_or_default();
    let chair_supply = if chair_supply_ids.is_empty() {
        "- none".to_string()
    } else {
        chair_supply_ids
            .iter()
            .map(|id| {
                let title = id
                    .strip_prefix("finding-")
                    .and_then(|index| index.parse::<usize>().ok())
                    .and_then(|index| findings.get(index.saturating_sub(1)))
                    .map(owner_loop_finding_title)
                    .unwrap_or_else(|| "title unavailable".to_string());
                format!("- {id} — {title}")
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    let trigger_line = trigger
        .map(|trigger| format!("\nOverride trigger: {trigger}"))
        .unwrap_or_default();
    let grant_line = unexpired_grant_through
        .map(|round| format!("\nUnexpired owner grant: through round {round}."))
        .unwrap_or_default();
    let options =
        owner_loop_ask_options(OwnerLoopAskKind::Convergence, campaign_id, offered_rounds)
            .iter()
            .enumerate()
            .fold("\n".to_string(), |mut options, (index, option)| {
                options.push_str(&format!("\n{}. {}", index + 1, option.label));
                options
            });
    let seat_line = render_spec_round_seat_honesty(seating, false);
    let seat_line = (!seat_line.is_empty())
        .then(|| format!("\n{seat_line}"))
        .unwrap_or_default();
    format!(
        "Campaign {campaign_id} reached an owner decision point after round {round}.{seat_line}\nTrajectory (distinct blocking findings per round): {trajectory}\n{}\nChair supply:\n{chair_supply}\nAggregator read (the aggregator's own words; any counts in it are its own, not the module's): {}{trigger_line}{grant_line}\nRound report: {}{options}",
        render_owner_loop_finding_counts(findings, context.ledger.blocking_cluster_count()),
        context.assessment.read.trim(),
        report_path.display(),
    )
}

/// The owner-loop ask's count line, labelled with what each number counts.
///
/// `findings` is every finding the round ledger holds: each panel member's, the
/// aggregator's own (not its restatements of a member's), and the ones the
/// module adds itself after the aggregator replies. Only blocking findings are
/// merged: duplicates of one blocking finding form one cluster, and the
/// trajectory counts those clusters. Non-blocking findings are never merged, so
/// the round report lists one entry per blocking cluster plus every
/// non-blocking finding. The aggregator's `read` is free text it wrote before
/// the module added its own findings, so its numbers can differ from these.
pub fn render_owner_loop_finding_counts(
    findings: &[SpecFinding],
    distinct_blocking: usize,
) -> String {
    let blocking = findings.iter().filter(|finding| finding.blocking).count();
    let mechanical = findings
        .iter()
        .filter(|finding| is_mechanical_spec_finding(finding))
        .count();
    let mechanical = if mechanical == 0 {
        String::new()
    } else {
        format!(", including {mechanical} mechanical (added by the module's own checks)")
    };
    format!(
        "Findings: {distinct_blocking} distinct blocking after merging duplicate blocking findings ({blocking} blocking as filed); {} filed in all{mechanical}; non-blocking findings are not merged",
        findings.len()
    )
}

/// `prior_over_budget_refusals` counts this round's earlier merge replies the
/// budget already refused. The first over-budget fold gets one reask, the second
/// parks. Counting refusals rather than the attempt ordinal matters because a
/// merge whose first attempt died on transport arrives as attempt 2 with no
/// budget history, and must still get its reask.
pub fn spec_fold_budget_action(
    prior_over_budget_refusals: usize,
    previous: &BTreeMap<String, String>,
    candidate: &BTreeMap<String, String>,
) -> SpecFoldBudgetAction {
    let raw_bytes = candidate.values().map(String::len).sum::<usize>();
    let exempt_sections = candidate
        .keys()
        .filter(|section| spec_section_key(section) == SPEC_REFIRE_RULINGS_SECTION)
        .cloned()
        .collect::<Vec<_>>();
    let exempt_bytes = candidate
        .iter()
        .filter(|(section, _)| spec_section_key(section) == SPEC_REFIRE_RULINGS_SECTION)
        .map(|(_, body)| body.len())
        .sum::<usize>();
    let total_bytes = raw_bytes.saturating_sub(exempt_bytes);
    if total_bytes <= SPEC_DRAFT_MAX_BYTES {
        return SpecFoldBudgetAction::Accept;
    }
    let sections = candidate
        .iter()
        .map(|(section, body)| {
            let bytes = body.len();
            let previous_bytes = previous.get(section).map_or(0, String::len);
            SpecFoldSectionBudget {
                section: section.clone(),
                bytes,
                delta_bytes: i64::try_from(bytes).unwrap_or(i64::MAX)
                    - i64::try_from(previous_bytes).unwrap_or(i64::MAX),
            }
        })
        .collect();
    let refusal = SpecFoldOverBudget {
        sections,
        total_bytes,
        raw_bytes,
        exempt_bytes,
        exempt_sections,
        ceiling_bytes: SPEC_DRAFT_MAX_BYTES,
        recovered_bytes: None,
        candidate_path: None,
    };
    if prior_over_budget_refusals == 0 {
        SpecFoldBudgetAction::Reask(refusal)
    } else {
        SpecFoldBudgetAction::Park(refusal)
    }
}

/// How many earlier merge attempts of this round the fold budget refused.
pub fn spec_prior_fold_over_budget_refusals(
    attempts: &[LlmAttemptRecord],
    current: &LlmAttemptRecord,
) -> usize {
    attempts
        .iter()
        .filter(|row| {
            row.attempt_id != current.attempt_id
                && row.phase == current.phase
                && row.round == current.round
                && row.subject_key == current.subject_key
                && row
                    .error_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .is_some_and(|error| {
                        error.get("code").and_then(Value::as_str) == Some(FOLD_OVER_BUDGET)
                    })
        })
        .count()
}

pub fn spec_prior_fold_over_budget_total(
    attempts: &[LlmAttemptRecord],
    current: &LlmAttemptRecord,
) -> Option<usize> {
    attempts
        .iter()
        .filter(|row| {
            row.attempt_id != current.attempt_id
                && row.phase == current.phase
                && row.round == current.round
                && row.subject_key == current.subject_key
        })
        .filter_map(|row| {
            let error = serde_json::from_str::<Value>(row.error_json.as_deref()?).ok()?;
            (error.get("code").and_then(Value::as_str) == Some(FOLD_OVER_BUDGET))
                .then(|| error.get("total_bytes").and_then(Value::as_u64))
                .flatten()
                .and_then(|bytes| usize::try_from(bytes).ok())
        })
        .max()
}

pub fn spec_document_size_line(document: &SpecDocument) -> String {
    let sections = document
        .sections
        .iter()
        .map(|(section, body)| (section.clone(), body.len()))
        .collect::<Vec<_>>();
    let raw_bytes = sections.iter().map(|(_, bytes)| *bytes).sum::<usize>();
    let exempt_sections = sections
        .iter()
        .filter(|(section, _)| spec_section_key(section) == SPEC_REFIRE_RULINGS_SECTION)
        .map(|(section, _)| section.clone())
        .collect::<Vec<_>>();
    let exempt_bytes = sections
        .iter()
        .filter(|(section, _)| spec_section_key(section) == SPEC_REFIRE_RULINGS_SECTION)
        .map(|(_, bytes)| *bytes)
        .sum::<usize>();
    spec_size_line(
        raw_bytes,
        raw_bytes.saturating_sub(exempt_bytes),
        SPEC_DRAFT_MAX_BYTES,
        exempt_bytes,
        &exempt_sections,
    )
}

pub fn fold_over_budget_instruction(refusal: &SpecFoldOverBudget) -> String {
    let mut offenders = refusal
        .sections
        .iter()
        .filter(|section| {
            section.delta_bytes > 0
                && !refusal
                    .exempt_sections
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(&section.section))
        })
        .collect::<Vec<_>>();
    if offenders.is_empty() {
        offenders = refusal
            .sections
            .iter()
            .filter(|section| {
                !refusal
                    .exempt_sections
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(&section.section))
            })
            .collect();
        offenders.sort_by(|left, right| {
            right
                .bytes
                .cmp(&left.bytes)
                .then_with(|| left.section.cmp(&right.section))
        });
        offenders.truncate(1);
    } else {
        offenders.sort_by(|left, right| {
            right
                .delta_bytes
                .cmp(&left.delta_bytes)
                .then_with(|| left.section.cmp(&right.section))
        });
    }
    let lines = offenders
        .iter()
        .map(|section| {
            if section.delta_bytes > 0 {
                format!(
                    "{} grew {} bytes to {}",
                    section.section,
                    format_fold_budget_bytes(section.delta_bytes as usize),
                    format_fold_budget_bytes(section.bytes)
                )
            } else {
                format!(
                    "{} is {} bytes",
                    section.section,
                    format_fold_budget_bytes(section.bytes)
                )
            }
        })
        .collect::<Vec<_>>()
        .join("; ");
    let names = offenders
        .iter()
        .map(|section| section.section.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let size_line = spec_size_line(
        refusal.raw_bytes,
        refusal.total_bytes,
        refusal.ceiling_bytes,
        refusal.exempt_bytes,
        &refusal.exempt_sections,
    );
    let recovered = refusal
        .recovered_bytes
        .map(|bytes| {
            format!(
                " consolidation recovered {} bytes; {} bytes needed.",
                format_fold_budget_bytes(bytes),
                format_fold_budget_bytes(refusal.total_bytes.saturating_sub(refusal.ceiling_bytes))
            )
        })
        .unwrap_or_default();
    format!(
        "{size_line}\n{lines}; remove at least {} bytes. Consolidate {names}, do not append.{recovered}",
        format_fold_budget_bytes(refusal.total_bytes.saturating_sub(refusal.ceiling_bytes)),
    )
}

pub fn spec_round_fold_path(directory: &Path, round: i64) -> PathBuf {
    directory.join(format!("round-{round}-spec.md"))
}

pub fn publish_spec_round_fold(
    directory: &Path,
    consult_id: &str,
    round: i64,
    document: &SpecDocument,
) -> std::io::Result<PathBuf> {
    let path = spec_round_fold_path(directory, round);
    if path.is_file() {
        return Ok(path);
    }
    std::fs::create_dir_all(directory)?;
    let temporary = directory.join(format!(".round-fold-{}.tmp", mint_uuid_like()));
    let body = render_spec_fold_text(document);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    let result = (|| {
        std::io::Write::write_all(&mut file, body.as_bytes())?;
        prefrontal_base::tracked_io::credit(
            prefrontal_core::write_ledger::Domain::Artifacts,
            consult_id,
            body.len() as u64,
            body.len() as u64,
        );
        // A show request can race the merge writer. Publish complete bytes
        // without replacing a file another writer already published.
        match std::fs::hard_link(&temporary, &path) {
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && path.is_file() => {
                Ok(())
            }
            result => result,
        }
    })();
    drop(file);
    let _ = std::fs::remove_file(temporary);
    result.map(|()| path)
}

pub fn persist_spec_fold_candidate(
    task_outputs: &Path,
    consult_id: &str,
    document: &SpecDocument,
) -> Result<String, String> {
    let directory = task_outputs.join(format!("consult-{consult_id}"));
    std::fs::create_dir_all(&directory).map_err(|error| {
        format!(
            "create fold candidate directory {}: {error}",
            directory.display()
        )
    })?;
    let path = directory.join("fold-candidate-over-budget.md");
    let body = render_spec_fold_text(document);
    prefrontal_base::tracked_io::write(
        prefrontal_core::write_ledger::Domain::Artifacts,
        "",
        &path,
        body,
    )
    .map_err(|error| format!("write fold candidate {}: {error}", path.display()))?;
    Ok(path.to_string_lossy().into_owned())
}

pub fn fold_over_budget_error_json(refusal: &SpecFoldOverBudget) -> String {
    json!({
        "code": FOLD_OVER_BUDGET,
        "detail": fold_over_budget_instruction(refusal),
        "sections": refusal.sections.iter().map(|section| json!({
            "section": section.section,
            "bytes": section.bytes,
            "delta_bytes": section.delta_bytes,
        })).collect::<Vec<_>>(),
        "total_bytes": refusal.total_bytes,
        "raw_bytes": refusal.raw_bytes,
        "exempt_bytes": refusal.exempt_bytes,
        "exempt_sections": refusal.exempt_sections,
        "ceiling_bytes": refusal.ceiling_bytes,
        "recovered_bytes": refusal.recovered_bytes,
        "candidate_path": refusal.candidate_path,
    })
    .to_string()
}

pub const SPEC_REFIRE_MISSING_SECTION_STUB: &str =
    "(none - residual findings are ruled in the chair rulings section of this refire)";
