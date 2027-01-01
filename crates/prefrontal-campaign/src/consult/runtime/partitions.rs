//! Consult partitions.

use super::*;
use prefrontal_core::consult::types::PartitionAssessmentRecord;

pub(super) fn partition_review_paragraph(
    store: &dyn ConsultStore,
    consult: &ConsultRecord,
) -> Result<Option<String>, ManagerOpError> {
    if consult.role != ConsultRole::PartitionChild {
        return Ok(None);
    }
    let parent_id = consult
        .parent_consult_id
        .as_deref()
        .ok_or_else(|| ManagerOpError::corrupt("partition child has no parent"))?;
    let record = store
        .get_partition_planning_decision(parent_id)
        .map_err(ManagerOpError::store)?
        .ok_or_else(|| ManagerOpError::corrupt("partition parent has no planning decision"))?;
    let PartitionPlanningDecision::Promoted { plan } = record.decision else {
        return Err(ManagerOpError::corrupt(
            "partition parent has no promoted plan",
        ));
    };
    let partition_id = consult
        .partition_id
        .ok_or_else(|| ManagerOpError::corrupt("partition child has no partition id"))?;
    let files: Vec<String> =
        serde_json::from_str(&consult.resolved_scope_json).map_err(|error| {
            ManagerOpError::corrupt(format!("invalid partition file fence: {error}"))
        })?;
    let part_count = plan.partitions.len();
    let background_files = plan.background_files.unwrap_or_default();
    let list =
        |files: &[String]| -> String { files.iter().map(|file| format!("\n- `{file}`")).collect() };
    let shared = if background_files.is_empty() {
        String::new()
    } else {
        format!(
            "\nEvery part also has these files as background:{}",
            list(&background_files)
        )
    };
    Ok(Some(format!(
        "This review is split into {part_count} parts, each with its own reviewers. You have part {partition_id}. Its files:{}{shared}\nJudge the files of your part. Read any other file when you need it to understand them, but leave its faults to the part that has it. Do report a fault that only shows where your files and another file meet, and name both files.",
        list(&files)
    )))
}

impl CampaignService {
    /// After classify, AUDIT/DESIGN_REVIEW consults run the deterministic splitter.
    /// Returns Some(advanced) when the consult was promoted to a partition parent
    /// (or a CAS race lost and the driver should re-read). None keeps the standalone path.
    pub async fn maybe_promote_partition_parent(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Option<bool>, ManagerOpError> {
        if snapshot.consult.role != ConsultRole::Standalone
            || snapshot.consult.kind != ConsultKind::Verdict
            || snapshot.consult.phase != LifecyclePhase::Classify
        {
            return Ok(None);
        }
        let executed = executed_plan(snapshot)?;
        let class = ConsultClass::parse_alias(&executed.class).unwrap_or(ConsultClass::Evaluate);
        if !matches!(class, ConsultClass::Audit | ConsultClass::DesignReview) {
            return Ok(None);
        }
        let decision = match ports
            .store()
            .get_partition_planning_decision(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?
        {
            Some(record) => record.decision,
            None => {
                let budget = self
                    .consult_package_ceiling(ports, snapshot)
                    .await?
                    .map_or(8_000, |ceiling| ceiling.tokens) as u64;
                let max_partitions = partition_max_partitions(snapshot);
                let decision = match plan_partition_decision_off_runtime(
                    &snapshot.consult,
                    budget,
                    max_partitions,
                )
                .await
                {
                    Ok(decision) => decision,
                    Err(error) => {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] partition feasibility failed for {}: {error}; staying standalone",
                            snapshot.consult.consult_id
                        );
                        return Ok(None);
                    }
                };
                let _ = ports
                    .store()
                    .record_partition_planning_decision(
                        &snapshot.consult.consult_id,
                        &decision,
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error))?;
                decision
            }
        };
        match decision {
            PartitionPlanningDecision::Monolithic { .. } => Ok(None),
            PartitionPlanningDecision::Promoted { .. } => {
                let outcome = ports
                    .store()
                    .promote_to_partition_parent(
                        &snapshot.consult.consult_id,
                        snapshot.consult.phase_epoch,
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error))?;
                Ok(Some(matches!(
                    outcome,
                    PartitionPromotionOutcome::Applied { .. }
                )))
            }
        }
    }

    pub async fn drive_partition_parent_plan(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let decision = ports
            .store()
            .get_partition_planning_decision(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?
            .ok_or_else(|| ManagerOpError::corrupt("partition parent has no planning decision"))?;
        let PartitionPlanningDecision::Promoted { plan } = decision.decision else {
            return Err(ManagerOpError::corrupt(
                "partition parent has a monolithic planning decision",
            ));
        };
        let plan_view = snapshot.plan_view.as_ref().ok_or_else(|| {
            ManagerOpError::corrupt("partition parent has no qualified plan view")
        })?;
        let envelope = seeded_envelope_from_plan_view(plan_view, &plan.plan_digest)?;
        let mut child_ids = Vec::new();
        for partition in &plan.partitions {
            let outcome = ports
                .store()
                .create_partition_child(
                    &CreatePartitionChildInput {
                        parent_consult_id: snapshot.consult.consult_id.clone(),
                        partition_id: partition.partition_id,
                        generation: partition.generation,
                        envelope: envelope.clone(),
                    },
                    now_ms(),
                )
                .map_err(|error| ManagerOpError::store(error))?;
            let child = match outcome {
                PartitionCreateOutcome::Created(child)
                | PartitionCreateOutcome::Existing(child) => child,
            };
            child_ids.push(child.consult.consult_id);
        }
        let transitioned = ports
            .store()
            .transition_consult(
                &snapshot.consult.consult_id,
                ConsultPhase::Plan,
                snapshot.consult.phase_epoch,
                ConsultPhase::AwaitChildren,
                -1,
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error))?;
        if !matches!(transitioned, ConsultCasOutcome::Applied { .. }) {
            return Ok(false);
        }
        for child_id in child_ids {
            self.kick_consult(ports.as_ref(), child_id);
        }
        Ok(true)
    }

    pub async fn drive_partition_parent_await_children(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let children = ports
            .store()
            .list_partition_children(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?;
        if children.is_empty() {
            return Err(ManagerOpError::corrupt(
                "partition parent is awaiting children but none are bound",
            ));
        }
        let now = now_ms();
        let mut all_terminal = true;
        let mut child_is_cooled = false;
        for child in &children {
            if !child.consult.phase.is_terminal() {
                all_terminal = false;
                // Retry backoff doesn't mean the child exhausted its drive loop.
                // The child's own failure budget governs those retries.
                child_is_cooled |= self.consult.is_drive_cooled(&child.consult.consult_id, now);
                self.kick_consult(ports.as_ref(), child.consult.consult_id.clone());
                continue;
            }
            self.ensure_partition_child_assessment(ports.as_ref(), child)
                .await?;
        }
        if !all_terminal {
            let skipped_cycles = self
                .consult
                .note_partition_child_skip_cycle(&snapshot.consult.consult_id, child_is_cooled);
            if skipped_cycles >= PARTITION_CHILD_SKIP_CYCLE_CAP {
                self.terminalize_consult(
                    ports.clone(),
                    snapshot,
                    ConsultPhase::Failed,
                    "partition_child_drive_cap_exhausted",
                    None,
                )
                .await?;
            }
            return Ok(false);
        }
        self.consult
            .clear_partition_child_skip_cycle(&snapshot.consult.consult_id);
        let transitioned = ports
            .store()
            .transition_consult(
                &snapshot.consult.consult_id,
                ConsultPhase::AwaitChildren,
                snapshot.consult.phase_epoch,
                ConsultPhase::Synthesize,
                -1,
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error))?;
        Ok(matches!(transitioned, ConsultCasOutcome::Applied { .. }))
    }

    pub async fn ensure_partition_child_assessment(
        &self,
        ports: &dyn CampaignPorts,
        child: &prefrontal_core::consult::types::PartitionChildRecord,
    ) -> Result<(), ManagerOpError> {
        if ports
            .store()
            .has_partition_assessment(&child.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?
        {
            return Ok(());
        }
        self.build_and_bank_partition_child_assessment(ports, child)?;
        Ok(())
    }

    fn build_and_bank_partition_child_assessment(
        &self,
        ports: &dyn CampaignPorts,
        child: &prefrontal_core::consult::types::PartitionChildRecord,
    ) -> Result<PartitionAssessmentRecord, ManagerOpError> {
        let partition_id = child
            .consult
            .partition_id
            .ok_or_else(|| ManagerOpError::corrupt("partition child is missing partition_id"))?;
        let generation = child.consult.partition_generation.ok_or_else(|| {
            ManagerOpError::corrupt("partition child is missing partition_generation")
        })?;
        let assessment = if child.consult.phase == LifecyclePhase::Failed
            || child.consult.terminal_reason.as_deref() == Some("canceled")
        {
            let reason = match child.consult.terminal_reason.as_deref() {
                Some("member_died") | Some("panel_exhausted") => {
                    ChildFailureReasonV1::PanelExhausted
                }
                Some("phase_state_lost") => ChildFailureReasonV1::PhaseStateLost,
                _ => ChildFailureReasonV1::MemberDied,
            };
            build_failed_partition_assessment(
                partition_id,
                generation,
                child.fence_digest.clone(),
                reason,
            )
            .map_err(ManagerOpError::corrupt)?
        } else {
            let child_snapshot = ports
                .store()
                .get_consult_snapshot(&child.consult.consult_id)
                .map_err(|error| ManagerOpError::store(error))?
                .ok_or_else(|| ManagerOpError::corrupt("partition child disappeared"))?;
            let class = child_snapshot
                .plan_view
                .as_ref()
                .map(|view| view.consult_class())
                .unwrap_or(ConsultClass::Audit);
            let evidence = ports
                .store()
                .list_consult_evidence(&child.consult.consult_id, None)
                .map_err(|error| ManagerOpError::store(error))?;
            let statuses = evidence_statuses(&evidence);
            // The child seated its own panel, so its own round 0 decides whether
            // it was a panel of one; the envelope the parent seeded is only the
            // fallback for a child record without a policy width.
            let child_round_zero = ports
                .store()
                .list_panel_rounds(&child.consult.consult_id)
                .map_err(|error| ManagerOpError::store(error))?
                .into_iter()
                .find(|round| round.round == 0);
            let panel_of_one = frozen_panel_of_one(&child_snapshot, child_round_zero.as_ref())?;
            // The store records {"dead_member":true} for attempts that died
            // without a review. Only decoded reviews belong in the assessment.
            let (verdict_rows, verdicts, failures) =
                decoded_member_verdicts(child_snapshot.member_verdicts.iter());
            self.record_member_decode_failures(ports, &failures)?;
            let surviving = verdict_rows
                .iter()
                .map(|verdict| verdict.member_key.as_str())
                .collect::<BTreeSet<_>>()
                .len();
            build_partition_assessment_from_rows(PartitionAssessmentRowsInput {
                partition_id,
                generation,
                fence_digest: child.fence_digest.clone(),
                verdict_rows: verdict_rows
                    .iter()
                    .zip(verdicts)
                    .map(|(row, verdict)| {
                        let mut row = (**row).clone();
                        row.verdict_json =
                            serde_json::to_string(&verdict).expect("decoded verdict serializes");
                        row
                    })
                    .collect(),
                evidence_statuses: statuses,
                consult_class: class,
                gatherer_failed: child.consult.gatherer_failed,
                surviving_members: surviving.max(1),
                panel_of_one,
                sentinels: Vec::new(),
                residual_gaps: Vec::new(),
            })
            .map_err(ManagerOpError::corrupt)?
        };
        let outcome = ports
            .store()
            .record_partition_assessment(&child.consult.consult_id, &assessment, now_ms())
            .map_err(|error| ManagerOpError::store(error))?;
        match outcome {
            WriteOnceOutcome::Inserted(record)
            | WriteOnceOutcome::ExistingIdentical(record)
            | WriteOnceOutcome::ExistingMismatch(record) => Ok(record),
        }
    }

    pub fn partition_child_panel_refusal(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Value, ManagerOpError> {
        let round = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?
            .into_iter()
            .find(|round| round.round == 0);
        let shortfall = round
            .as_ref()
            .and_then(|round| round.shortfall_json.as_deref())
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let plan = serde_json::to_value(executed_plan(snapshot)?)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let requested = shortfall
            .as_ref()
            .and_then(|shortfall| shortfall["requested"].as_u64())
            .map(|count| count as usize)
            .or_else(|| panel_requested_size(&plan));
        let seated = round
            .as_ref()
            .and_then(|round| serde_json::from_str::<Value>(&round.panel_json).ok())
            .and_then(|panel| {
                panel
                    .as_array()
                    .map(|slots| slots.iter().filter(|slot| !slot.is_null()).count())
            });
        let reset = shortfall
            .as_ref()
            .and_then(|shortfall| shortfall["earliestResetAtMs"].as_i64())
            .filter(|time| *time > 0)
            .or_else(|| earliest_panel_reset(shortfall.as_ref()));
        Ok(json!({
            "requested": requested, "seated": seated,
            "earliestResetAtMs": reset, "shortfall": shortfall,
        }))
    }

    pub async fn drive_partition_parent_synthesize(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        if let Some(synthesis) = &snapshot.synthesis_result {
            let mut result: Value = serde_json::from_str(&synthesis.result_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            // An older saved parent summary may predate refusal details. Recover
            // the child's persisted seating decision before reporting its failure.
            if let Some(partitions) = result["partitions"].as_array_mut() {
                for partition in partitions {
                    if partition["terminalReason"] == "panel_unavailable"
                        && !partition["panelRefusal"].is_object()
                    {
                        let child_id = partition["childConsultId"].as_str().ok_or_else(|| {
                            ManagerOpError::corrupt("refused partition missing child id")
                        })?;
                        let child = ports
                            .store()
                            .get_consult_snapshot(child_id)
                            .map_err(ManagerOpError::store)?
                            .ok_or_else(|| {
                                ManagerOpError::corrupt("refused partition child disappeared")
                            })?;
                        partition["panelRefusal"] =
                            self.partition_child_panel_refusal(ports.as_ref(), &child)?;
                    }
                }
            }
            let (phase, reason) = partition_parent_terminal_outcome(&result);
            let mut terminal_snapshot = snapshot.clone();
            terminal_snapshot
                .synthesis_result
                .as_mut()
                .unwrap()
                .result_json = result.to_string();
            self.terminalize_consult(ports.clone(), &terminal_snapshot, phase, &reason, None)
                .await?;
            return Ok(false);
        }
        let result = self
            .partition_parent_result(ports.as_ref(), snapshot)
            .await?;
        let banked = ports
            .store()
            .bank_partition_parent_synthesis(
                &snapshot.consult.consult_id,
                snapshot.consult.phase_epoch,
                &result.to_string(),
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error))?;
        Ok(matches!(banked, FenceOutcome::Applied(())))
    }

    pub async fn partition_parent_result(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Value, ManagerOpError> {
        let children = ports
            .store()
            .list_partition_children(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let decision = ports
            .store()
            .get_partition_planning_decision(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?
            .ok_or_else(|| ManagerOpError::corrupt("partition parent missing planning decision"))?;
        let plan = match &decision.decision {
            PartitionPlanningDecision::Promoted { plan } => plan,
            PartitionPlanningDecision::Monolithic { .. } => {
                return Err(ManagerOpError::corrupt(
                    "partition parent synthesize saw monolithic decision",
                ))
            }
        };
        let mut partition_sections = Vec::new();
        let mut unknown_sends = Vec::new();
        let mut child_narratives = Vec::new();
        let mut degraded = Vec::new();
        let partition_capped = plan
            .sentinels
            .iter()
            .any(|sentinel| matches!(sentinel, PartitionSentinelV1::PartitionCapped));
        for child in &children {
            let assessment = match ports
                .store()
                .get_partition_assessment(&child.consult.consult_id)
                .map_err(|error| ManagerOpError::store(error))?
            {
                Some(record) => record,
                None => self.build_and_bank_partition_child_assessment(ports, child)?,
            };
            let child_snapshot = ports
                .store()
                .get_consult_snapshot(&child.consult.consult_id)
                .map_err(|error| ManagerOpError::store(error))?
                .ok_or_else(|| ManagerOpError::corrupt("partition child disappeared"))?;
            unknown_sends.extend(reporting::unknown_spending_sends(&child_snapshot));
            let child_result = child_snapshot
                .synthesis_result
                .as_ref()
                .and_then(|result| serde_json::from_str::<Value>(&result.result_json).ok());
            let (usable_rows, _, member_failures) =
                decoded_member_verdicts(child_snapshot.member_verdicts.iter());
            // Failure prose is diagnostic material, not a review of the fenced files.
            let has_material = child.consult.phase == LifecyclePhase::Done
                && !assessment.assessment.sentinels.iter().any(|sentinel| {
                    matches!(
                        sentinel,
                        prefrontal_core::consult::AssessmentSentinelV1::ChildFailed(_)
                    )
                })
                && (!usable_rows.is_empty()
                    || child_result
                        .as_ref()
                        .is_some_and(consult_result_has_material));
            let failure_reason = if !has_material && child.consult.phase != LifecyclePhase::Failed {
                Some("no_partition_material")
            } else {
                child.consult.terminal_reason.as_deref()
            };
            let panel_refusal = if failure_reason == Some("panel_unavailable") {
                Some(self.partition_child_panel_refusal(ports, &child_snapshot)?)
            } else {
                None
            };
            let narrative = child_result
                .as_ref()
                .and_then(|value| {
                    value
                        .get("narrative")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
                .unwrap_or_else(|| {
                    if child.consult.phase == LifecyclePhase::Failed {
                        format!(
                            "Partition {} failed: {}.",
                            assessment.assessment.partition_id,
                            child
                                .consult
                                .terminal_reason
                                .as_deref()
                                .unwrap_or("unknown")
                        )
                    } else {
                        String::new()
                    }
                });
            if !has_material {
                degraded.push(json!({
                    "partitionId": assessment.assessment.partition_id,
                    "childConsultId": child.consult.consult_id,
                    "terminalReason": failure_reason,
                    "sentinels": assessment.assessment.sentinels,
                    "fileFence": serde_json::from_str::<Value>(&child.fence_json).unwrap_or(Value::Null),
                    "panelRefusal": panel_refusal,
                }));
            }
            let output_path = self
                .consult_output_path(ports, &child.consult.consult_id)?
                .unwrap_or_default();
            partition_sections.push(json!({
                "partitionId": assessment.assessment.partition_id,
                "generation": assessment.assessment.generation,
                "childConsultId": child.consult.consult_id,
                "phase": child.consult.phase.token(),
                "terminalReason": failure_reason,
                "hasMaterial": has_material,
                "panelRefusal": panel_refusal,
                "fileFence": serde_json::from_str::<Value>(&child.fence_json).unwrap_or(Value::Null),
                "assessment": assessment.assessment,
                "outputPath": output_path,
                "narrative": narrative,
                "verdict": child_result.as_ref().map(|result| json!({
                    "narrative": result["narrative"],
                    "recommendation": result["recommendation"],
                    "verdict": result["verdict"],
                })),
                "memberFailures": member_failures,
            }));
            if has_material {
                let review = json!({
                    "narrative": narrative,
                    "recommendation": child_result.as_ref().map(|result| &result["recommendation"]),
                    "verdict": child_result.as_ref().map(|result| &result["verdict"]),
                });
                child_narratives.push(format!(
                    "### Partition {}\n{}",
                    assessment.assessment.partition_id,
                    render_consult_markdown(&review).0
                ));
            }
        }
        let collisions = cross_partition_file_collisions(plan);
        let narrative = child_narratives.join("\n\n");
        let mut notes = Vec::new();
        if partition_capped {
            notes.push("partition_capped");
        }
        if !degraded.is_empty() {
            notes.push("degraded_partitions");
        }
        let mut result = json!({
            "label": "partition_parent",
            "partitionCount": plan.partitions.len(),
            "partitionCapped": partition_capped,
            "partitions": partition_sections,
            "crossPartitionCollisions": collisions,
            "degradedPartitions": degraded,
            "planDigest": plan.plan_digest,
            "splitterBasis": plan.splitter_basis.token(),
            "sentinels": plan.sentinels,
            "narrative": narrative,
            "notes": notes,
            // Child syntheses only; never raw member verdicts: keep the parent
            // report inside the aggregator budget.
            "childSyntheses": child_narratives,
        });
        if !unknown_sends.is_empty() {
            result["unknownSpendingSends"] = json!(unknown_sends);
        }
        Ok(result)
    }

    pub fn partition_parent_review_shortfall(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Option<String>, ManagerOpError> {
        let children = ports
            .store()
            .list_partition_children(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let mut parts = Vec::new();
        for child in children.iter().filter(|child| child.active) {
            let child_snapshot = ports
                .store()
                .get_consult_snapshot(&child.consult.consult_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt("partition child disappeared while counting reviews")
                })?;
            let round_zero = self.consult_round_zero(ports, &child.consult.consult_id)?;
            let Some(delivery) = consult_review_delivery(
                &child_snapshot,
                round_zero.as_ref(),
                child
                    .consult
                    .terminal_reason
                    .as_deref()
                    .unwrap_or("incomplete"),
            ) else {
                // A broken or incomplete plan must still be able to terminalize.
                // Omit the count rather than assert an unverifiable planned width.
                return Ok(None);
            };
            parts.push(delivery);
        }
        if let Some(decision) = ports
            .store()
            .get_partition_planning_decision(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?
        {
            if let PartitionPlanningDecision::Promoted { plan } = decision.decision {
                for partition in &plan.partitions {
                    if children.iter().any(|child| {
                        child.active
                            && child.consult.partition_id == Some(partition.partition_id)
                            && child.consult.partition_generation == Some(partition.generation)
                    }) {
                        continue;
                    }
                    // A failure can stop child creation partway through the plan.
                    // Unstarted parts still have planned seats, but no verdicts.
                    let Some(planned) = snapshot
                        .plan_view
                        .as_ref()
                        .and_then(|view| view.executed_plan())
                        .and_then(panel_requested_size)
                    else {
                        return Ok(None);
                    };
                    parts.push(ConsultReviewDelivery {
                        planned,
                        seats: BTreeSet::new(),
                        models: BTreeSet::new(),
                        model_reasons: Vec::new(),
                        unfilled: planned,
                    });
                }
            }
        }
        Ok(partition_review_shortfall(&parts))
    }

    pub async fn terminalize_partition_child(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        terminal_phase: ConsultPhase,
        reason: &str,
        result: &Value,
        now: i64,
    ) -> Result<ConsultCasOutcome, ManagerOpError> {
        let expected_phase = ConsultPhase::parse(snapshot.consult.phase.token())
            .ok_or_else(|| ManagerOpError::corrupt("partition child has campaign phase"))?;
        let outcome = ports
            .store()
            .terminalize_consult_silent(
                &snapshot.consult.consult_id,
                expected_phase,
                snapshot.consult.phase_epoch,
                terminal_phase,
                reason,
                now,
            )
            .map_err(ManagerOpError::store)?;
        if matches!(outcome, ConsultCasOutcome::Applied { .. }) {
            self.consult.evict_terminal(&snapshot.consult.consult_id);
            let folder = self.report_folder(ports, &snapshot.consult).await;
            // Children have no notify intent to carry an artifact failure to the caller.
            log_consult_output_error(
                &snapshot.consult.consult_id,
                stage_consult_output(
                    &folder.path,
                    &snapshot.consult,
                    result,
                    terminal_phase,
                    reason,
                )
                .and_then(StagedConsultOutput::publish),
            );
        }
        Ok(outcome)
    }

    pub async fn cascade_cancel_partition_children(
        &self,
        ports: &dyn CampaignPorts,
        parent_consult_id: &str,
    ) {
        let Ok(children) = ports.store().list_partition_children(parent_consult_id) else {
            return;
        };
        for child in children {
            if child.consult.phase.is_terminal() {
                continue;
            }
            let Ok(Some(snapshot)) = ports
                .store()
                .get_consult_snapshot(&child.consult.consult_id)
            else {
                continue;
            };
            // Silent cancel: children never notify, and calling terminalize_consult here
            // would recurse through the parent-cancel cascade.
            let _ = self
                .terminalize_partition_child(
                    ports,
                    &snapshot,
                    ConsultPhase::Failed,
                    "canceled",
                    &json!({
                        "degraded": true,
                        "terminal_reason": "canceled",
                        "parent_canceled": true,
                    }),
                    now_ms(),
                )
                .await;
        }
    }
}

pub fn consult_result_has_material(result: &Value) -> bool {
    if result.get("failure").is_some_and(Value::is_object)
        || result["notes"].as_array().is_some_and(|notes| {
            notes
                .iter()
                .any(|note| note == "no_surviving_panel_members")
        })
    {
        return false;
    }
    let verdict = match &result["verdict"] {
        Value::String(text) => !text.trim().is_empty(),
        Value::Array(entries) => !entries.is_empty(),
        Value::Object(fields) => !fields.is_empty(),
        _ => false,
    };
    verdict
        || result["narrative"]
            .as_str()
            .is_some_and(|text| !text.trim().is_empty())
        || ["recommendation", "verdicts"].iter().any(|key| {
            result[*key]
                .as_array()
                .is_some_and(|entries| !entries.is_empty())
        })
}

pub fn partition_has_material(partition: &Value) -> bool {
    if partition["phase"] != "done"
        || partition["assessment"]["sentinels"]
            .as_array()
            .is_some_and(|sentinels| {
                sentinels
                    .iter()
                    .any(|sentinel| sentinel["sentinel"] == "child_failed")
            })
    {
        return false;
    }
    partition["hasMaterial"].as_bool().unwrap_or_else(|| {
        // Older saved parent results lack hasMaterial. Count only a completed
        // child's review text or verdicts, not prose explaining why it failed.
        partition["assessment"]["verdicts"]
            .as_array()
            .is_some_and(|rows| !rows.is_empty())
            || consult_result_has_material(partition)
    })
}

pub fn partition_failure_summary(partition: &Value) -> String {
    let id = partition["partitionId"].as_u64().unwrap_or(0);
    let reason = partition["terminalReason"]
        .as_str()
        .filter(|reason| *reason != "completed")
        .unwrap_or("no_partition_material");
    let mut summary = format!("partition {id}: {reason}");
    if reason == "panel_unavailable" {
        let refusal = &partition["panelRefusal"];
        if refusal.is_object() {
            let requested = refusal["requested"]
                .as_u64()
                .map(|count| count.to_string())
                .unwrap_or_else(|| "unknown".to_string());
            let seated = refusal["seated"]
                .as_u64()
                .map(|count| count.to_string())
                .unwrap_or_else(|| "unknown".to_string());
            let reset = refusal["earliestResetAtMs"]
                .as_i64()
                .map(|time| time.to_string())
                .unwrap_or_else(|| "unknown".to_string());
            summary.push_str(&format!(
                " ({seated}/{requested} seats; routing's earliest next check at {reset})"
            ));
        }
        if let Some(causes) = refusal["shortfall"]["causes"].as_array() {
            let causes = causes
                .iter()
                .map(|cause| {
                    let model = cause["model"].as_str().unwrap_or("unknown model");
                    let reason = cause["reason"].as_str().unwrap_or("unknown cause");
                    match cause["detail"].as_str() {
                        Some(detail) => format!("{model}: {reason} ({detail})"),
                        None => format!("{model}: {reason}"),
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            if !causes.is_empty() {
                summary.push_str(&format!("; {causes}"));
            }
        }
    }
    summary
}

pub fn partition_parent_terminal_outcome(result: &Value) -> (ConsultPhase, String) {
    let partitions = result["partitions"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let planned = result["partitionCount"]
        .as_u64()
        .map(|count| count as usize)
        .unwrap_or(partitions.len());
    // A completed partition is independently useful, even if every other fence
    // was lost. This does not change how many reviewers a child must retain.
    let minimum = 1;
    let surviving = partitions
        .iter()
        .filter(|partition| partition_has_material(partition))
        .count();
    if surviving >= minimum {
        return (ConsultPhase::Done, "completed".to_string());
    }
    let code = if !partitions.is_empty()
        && partitions
            .iter()
            .all(|partition| partition["phase"] == "failed")
    {
        "all_partitions_failed"
    } else {
        "partition_material_below_minimum"
    };
    let causes = partitions
        .iter()
        .filter(|partition| !partition_has_material(partition))
        .map(partition_failure_summary)
        .collect::<Vec<_>>()
        .join("; ");
    (ConsultPhase::Failed, format!("{code}: {surviving}/{planned} partitions have review material (minimum {minimum}); {causes}"))
}

pub fn partition_parent_report_header(result: &Value) -> String {
    let (phase, reason) = partition_parent_terminal_outcome(result);
    let mut lines = if phase == ConsultPhase::Failed {
        vec![
            format!("Failure: {reason}"),
            "Verdict: none banked".to_string(),
        ]
    } else {
        vec!["Verdict: present (read each partition's output file, listed below)".to_string()]
    };
    if let Some(partitions) = result["partitions"].as_array() {
        for partition in partitions {
            let output = partition["outputPath"]
                .as_str()
                .filter(|path| !path.is_empty())
                .unwrap_or("no output file");
            if partition_has_material(partition) {
                lines.push(format!(
                    "Partition {} verdict banked. Output: {output}",
                    partition["partitionId"]
                ));
                continue;
            }
            let fence = partition["fileFence"]
                .as_array()
                .map(|files| {
                    files
                        .iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .filter(|fence| !fence.is_empty())
                .unwrap_or_else(|| "scope unavailable".to_string());
            lines.push(format!(
                "Unreviewed {}. Its files need another round: {fence}. Output: {output}",
                partition_failure_summary(partition)
            ));
        }
    }
    lines.join("\n")
}

pub fn partition_max_partitions(snapshot: &ConsultSnapshot) -> usize {
    snapshot
        .consult
        .effective_config_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<EffectiveAthenaConfig>(raw).ok())
        .and_then(|config| config.partitioning)
        .and_then(|config| config.max_partitions)
        .filter(|value| *value >= 2)
        .unwrap_or(DEFAULT_MAX_PARTITIONS)
}

/// Size what the consult asks about (a commit range or named files), resolved in
/// the repository its evidence is pinned in, and decide whether to split it.
///
/// Finding the repository and resolving the commits the prompt names run Git, and
/// sizing a range diffs it, all synchronously. They run on Tokio's blocking pool so
/// the async worker that drives this consult stays free for other tasks meanwhile.
pub async fn plan_partition_decision_off_runtime(
    consult: &prefrontal_core::consult::ConsultRecord,
    budget: u64,
    max_partitions: usize,
) -> Result<PartitionPlanningDecision, String> {
    #[cfg(any(test, feature = "test-support"))]
    let consult_id = consult.consult_id.clone();
    let directory = consult.repository_root();
    let prompt_json = consult.prompt_json.clone();
    let evidence_head_sha = consult.evidence_head_sha.clone();
    let evidence_includes_json = consult.evidence_includes_json.clone();
    let planned = tokio::task::spawn_blocking(move || {
        #[cfg(any(test, feature = "test-support"))]
        if prefrontal_base::test_mode::active() {
            run_partition_planning_hook_for_test(&consult_id);
        }
        let repo_root = prefrontal_base::worktree::repository_root(&directory)
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from(&directory));
        crate::consult::partition_scope::plan_partition_decision(
            crate::consult::partition_scope::ConsultScopeSource {
                prompt_json: &prompt_json,
                evidence_head_sha: evidence_head_sha.as_deref(),
                evidence_includes_json: &evidence_includes_json,
            },
            &repo_root,
            budget,
            max_partitions,
        )
    })
    .await;
    match planned {
        Ok(decision) => decision,
        // A panic in the planner propagates to the drive as it did when the
        // planner ran inline.
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(format!("partition planning did not finish: {error}")),
    }
}

/// Test-only callbacks run on the planning thread just before a consult's
/// partition planning starts, keyed by consult id; each runs once.
#[cfg(any(test, feature = "test-support"))]
pub type PartitionPlanningHook = Box<dyn FnOnce() + Send>;

#[cfg(any(test, feature = "test-support"))]
pub static PARTITION_PLANNING_HOOKS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, PartitionPlanningHook>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(any(test, feature = "test-support"))]
pub fn set_partition_planning_hook_for_test(consult_id: &str, hook: PartitionPlanningHook) {
    PARTITION_PLANNING_HOOKS
        .lock()
        .expect("partition planning hooks poisoned")
        .insert(consult_id.to_owned(), hook);
}

#[cfg(any(test, feature = "test-support"))]
pub fn run_partition_planning_hook_for_test(consult_id: &str) {
    let hook = PARTITION_PLANNING_HOOKS
        .lock()
        .expect("partition planning hooks poisoned")
        .remove(consult_id);
    if let Some(hook) = hook {
        hook();
    }
}

pub fn seeded_envelope_from_plan_view(
    plan_view: &ConsultPlanView,
    parent_plan_digest: &str,
) -> Result<SeededPlanEnvelope, ManagerOpError> {
    let executed = plan_view
        .executed_plan()
        .cloned()
        .ok_or_else(|| ManagerOpError::corrupt("partition parent has no executed plan"))?;
    Ok(SeededPlanEnvelope {
        requested_plan: plan_view.requested_plan().clone(),
        executed_plan: executed,
        clamps: plan_view.clamps().to_vec(),
        requested_panel_of_one: plan_view.frozen_panel_of_one(),
        parent_plan_digest: parent_plan_digest.to_string(),
    })
}

pub fn cross_partition_file_collisions(
    plan: &prefrontal_core::consult::PartitionPlanV1,
) -> Vec<Value> {
    plan.interactions
        .iter()
        .map(|interaction| {
            json!({
                "leftPartitionId": interaction.left_partition_id,
                "rightPartitionId": interaction.right_partition_id,
                "leftPath": interaction.left_path,
                "rightPath": interaction.right_path,
            })
        })
        .collect()
}
