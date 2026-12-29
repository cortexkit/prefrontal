//! Spec draft validation.

use super::*;
use prefrontal_core::campaign::spec::parse_spec_fence_units;

impl CampaignService {
    pub(crate) async fn spec_project_folders(&self, caller_directory: &str) -> Vec<String> {
        use prefrontal_base::projects_consumer::{
            ProjectAdmission, ProjectResolveVia, RootIdentity, PROJECTS_CONSUMER_TIMEOUT,
        };

        let Ok(caller) = canonical_spec_caller(caller_directory) else {
            return Vec::new();
        };
        let caller = caller.to_string_lossy();
        // Use the registry census that launch admission uses, not the draft's
        // location or requested root. Only the caller's folder is allowed if
        // the registry cannot establish project membership.
        let Ok(ProjectAdmission::Resolved {
            via:
                ProjectResolveVia::Registered | ProjectResolveVia::Walk | ProjectResolveVia::Containment,
            gone: Some(false),
            scope,
            ..
        }) = tokio::time::timeout(
            PROJECTS_CONSUMER_TIMEOUT,
            self.ctx.projects_consumer.resolve_admission(&caller, None),
        )
        .await
        else {
            return Vec::new();
        };
        match scope.root_records {
            Some(records) => records
                .into_iter()
                .filter(|record| record.identity != Some(RootIdentity::Retired))
                .map(|record| record.root)
                .collect(),
            None => scope.roots,
        }
    }

    pub fn backfill_legacy_spec_draft_snapshot(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<(), ManagerOpError> {
        if snapshot.consult.kind != ConsultKind::Spec
            || snapshot.consult.phase == LifecyclePhase::Classify
            || ports
                .store()
                .has_spec_draft_snapshot(&snapshot.consult.consult_id)
                .map_err(ManagerOpError::store)?
        {
            return Ok(());
        }
        let campaign = ports
            .store()
            .get_campaign(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("spec campaign is missing"))?;
        let Some((reference, digest)) = campaign
            .spec_draft_path
            .as_deref()
            .zip(campaign.spec_draft_digest.as_deref())
        else {
            return Ok(());
        };
        self.validated_spec_draft_snapshot(
            ports,
            &snapshot.consult.consult_id,
            &snapshot.consult.caller_directory,
            reference,
            Some(digest),
            false,
        )?;
        Ok(())
    }

    pub fn mechanical_spec_classification(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<ClassifiedPlan, ManagerOpError> {
        let reference =
            draft_reference_from_prompt(&snapshot.consult.prompt_json).ok_or_else(|| {
                ManagerOpError::draft_invalid(format_spec_draft_shape_refusal(&[
                    "prompt is missing a draft: <path> reference".to_string(),
                ]))
            })?;
        let draft = self.validated_spec_draft_snapshot(
            ports,
            &snapshot.consult.consult_id,
            &snapshot.consult.caller_directory,
            &reference,
            None,
            true,
        )?;

        if let Some(source_id) = refired_from_from_prompt(&snapshot.consult.prompt_json) {
            let source = ports
                .store()
                .get_campaign(&source_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "spec refire source campaign {source_id} disappeared"
                    ))
                })?;
            let source_snapshot = ports
                .store()
                .get_consult_snapshot(&source_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "spec refire source consult {source_id} disappeared"
                    ))
                })?;
            let mut inherited: ClassifiedPlan = serde_json::from_value(
                source_snapshot
                    .plan_view
                    .as_ref()
                    .ok_or_else(|| {
                        ManagerOpError::corrupt(format!(
                            "spec refire source {source_id} has no classified plan"
                        ))
                    })?
                    .requested_plan()
                    .clone(),
            )
            .map_err(|error| {
                ManagerOpError::corrupt(format!(
                    "spec refire source {source_id} classified plan: {error}"
                ))
            })?;
            inherited.schema = 1;
            inherited.route = ClassifiedRoute::Spec;
            inherited.class = "SPEC".to_string();
            inherited.spec = Some(ClassifiedSpec {
                draft_path: draft.path,
                draft_digest: Some(draft.digest),
                complexity_estimate: source.spec_complexity_estimate.ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "spec refire source {source_id} has no complexity estimate"
                    ))
                })?,
                rigor_assessed: source.spec_rigor_assessed.ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "spec refire source {source_id} has no rigor assessment"
                    ))
                })?,
                rigor_user_ceiling: source.spec_rigor_user_ceiling,
                validation_only: draft.validation_only,
            });
            return Ok(inherited);
        }

        let (complexity_estimate, rigor_assessed) = spec_size_classification(draft.bytes.len());
        Ok(ClassifiedPlan {
            schema: 1,
            route: ClassifiedRoute::Spec,
            class: "SPEC".to_string(),
            evidence_mode: "shared".to_string(),
            execution_mode: "vocabulary-restricted".to_string(),
            panel_spec: ClassifiedPanelSpec {
                size: Some(4),
                iq_floor: Some(0.0),
                diversity: Some("family".to_string()),
                class: Some("SPEC".to_string()),
                temperature_spread: None,
            },
            gather: true,
            spec: Some(ClassifiedSpec {
                draft_path: draft.path,
                draft_digest: Some(draft.digest),
                complexity_estimate: complexity_estimate.to_string(),
                rigor_assessed: rigor_assessed.to_string(),
                rigor_user_ceiling: None,
                validation_only: draft.validation_only,
            }),
        })
    }

    pub fn validated_spec_draft_snapshot(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
        caller_directory: &str,
        reference: &str,
        expected_digest: Option<&str>,
        require_sections: bool,
    ) -> Result<ValidatedSpecDraft, ManagerOpError> {
        if let Some(snapshot) = ports
            .store()
            .get_spec_draft_snapshot(consult_id)
            .map_err(ManagerOpError::store)?
        {
            if expected_digest.is_some_and(|digest| digest != snapshot.draft_digest) {
                return Err(ManagerOpError::corrupt(format!(
                    "spec draft snapshot digest differs from campaign digest for {consult_id}"
                )));
            }
            if sha256_bytes(&snapshot.draft_bytes) != snapshot.draft_digest {
                return Err(ManagerOpError::corrupt(format!(
                    "spec draft snapshot bytes do not match their stored digest for {consult_id}"
                )));
            }
            return validate_spec_draft_snapshot_with_section_gate(
                PathBuf::from(&snapshot.draft_path),
                snapshot.draft_bytes,
                None,
                require_sections,
            )
            .map_err(ManagerOpError::corrupt);
        }

        // Rows created before snapshot storage deployed can drain safely only while the
        // caller's file still matches the digest frozen by the old campaign schema.
        let draft = if require_sections {
            validate_spec_draft_shape(caller_directory, reference, expected_digest)
        } else {
            validate_spec_draft(caller_directory, reference, expected_digest)
        }
        .map_err(ManagerOpError::corrupt)?;
        let snapshot = SpecDraftSnapshot {
            draft_path: draft.path.clone(),
            draft_digest: draft.digest.clone(),
            draft_bytes: draft.bytes.clone(),
        };
        match ports
            .store()
            .backfill_spec_draft_snapshot(consult_id, &snapshot, now_ms())
            .map_err(ManagerOpError::store)?
        {
            WriteOnceOutcome::ExistingIdentical(_) | WriteOnceOutcome::Inserted(_) => Ok(draft),
            WriteOnceOutcome::ExistingMismatch(_) => Err(ManagerOpError::corrupt(format!(
                "spec draft snapshot changed while backfilling legacy campaign {consult_id}"
            ))),
        }
    }

    pub fn ensure_spec_validation_marker(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        fallback: Option<bool>,
    ) -> Result<bool, ManagerOpError> {
        if let Some(marker) = ports
            .store()
            .get_spec_validation(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?
        {
            return Ok(marker.validation_only);
        }
        let validation_only = match fallback {
            Some(validation_only) => validation_only,
            None => requested_plan(snapshot)
                .ok()
                .and_then(|plan| plan.spec)
                .is_some_and(|spec| spec.validation_only),
        };
        let record = SpecValidationRecord {
            consult_id: snapshot.consult.consult_id.clone(),
            validation_only,
            requested_at: snapshot.consult.created_at,
        };
        match ports
            .store()
            .record_spec_validation(&record)
            .map_err(|error| ManagerOpError::store(error))?
        {
            WriteOnceOutcome::Inserted(_) | WriteOnceOutcome::ExistingIdentical(_) => {
                Ok(validation_only)
            }
            WriteOnceOutcome::ExistingMismatch(existing) => Err(ManagerOpError::corrupt(format!(
                "spec validation marker changed from {} to {}",
                existing.validation_only, validation_only
            ))),
        }
    }

    pub async fn spec_runtime_spec_drive_clarify_seam(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let campaign = self.ensure_campaign_lease(ports, &snapshot.consult.consult_id, now_ms())?;
        let Some(reference) = campaign.spec_draft_path.as_deref() else {
            return Err(ManagerOpError::corrupt("spec campaign has no draft path"));
        };
        let Some(digest) = campaign.spec_draft_digest.as_deref() else {
            return Err(ManagerOpError::corrupt("spec campaign has no draft digest"));
        };
        let draft = match self.validated_spec_draft_snapshot(
            ports,
            &snapshot.consult.consult_id,
            &snapshot.consult.caller_directory,
            reference,
            Some(digest),
            true,
        ) {
            Ok(draft) => draft,
            Err(error)
                if ports
                    .store()
                    .get_spec_draft_snapshot(&snapshot.consult.consult_id)
                    .map_err(ManagerOpError::store)?
                    .is_none() =>
            {
                // Campaigns created before draft snapshots were stored can only prove
                // their original input by matching the legacy digest. A mismatch cancels
                // those draining rows instead of reading unverified live bytes.
                let reason = format!("draft_drifted: {}", error.message);
                let _ = self
                    .cancel_spec_and_publish_failure(
                        ports,
                        snapshot,
                        CampaignPhase::Clarify,
                        &reason,
                    )
                    .await?;
                return Ok(true);
            }
            Err(error) => return Err(error),
        };
        self.ensure_spec_validation_marker(ports, snapshot, Some(draft.validation_only))?;
        let clarifications: Vec<Value> = serde_json::from_str(&campaign.clarifications_json)
            .map_err(|error| ManagerOpError::corrupt(format!("clarifications record: {error}")))?;
        let handled_asks = clarifications
            .iter()
            .filter_map(|entry| entry.get("ask_id").and_then(Value::as_str))
            .collect::<HashSet<_>>();
        for n in 1..=campaign.clarify_asks_used {
            let ask_id = format!("clarify-{}-n{n}", campaign.campaign_id);
            if handled_asks.contains(ask_id.as_str()) {
                continue;
            }
            let Some(ask) = AskStore::get(ports.store().as_ref(), &ask_id)
                .map_err(|error| ManagerOpError::store(error))?
            else {
                return Err(ManagerOpError::corrupt(format!(
                    "clarification ask {ask_id} was counted but is missing"
                )));
            };
            if let Some(answer) = ask.answer.as_deref() {
                ports
                    .store()
                    .record_clarification_answer(&RecordClarificationAnswerInput {
                        campaign_id: campaign.campaign_id.clone(),
                        ask_id,
                        answer: answer.to_string(),
                        now: now_ms(),
                    })?;
                ports.rearm_recovery(RecoveryRearmSite::SpecAnswer);
                return Ok(true);
            }
            if ask.canceled_at.is_some() || ask.auto_proceeded_at.is_some() {
                ports.store().record_clarification_assumption(
                    &RecordClarificationAssumptionInput {
                        campaign_id: campaign.campaign_id.clone(),
                        text: format!("No answer was supplied for clarification {}.", n),
                        // Both keys make the settle visible to the two dedup sets:
                        // ask_id for the handled-asks loop, question for the
                        // next-gap picker. Without them this arm looped forever.
                        ask_id: Some(ask_id),
                        question: Some(ask.question.clone()),
                        now: now_ms(),
                    },
                )?;
                ports.rearm_recovery(RecoveryRearmSite::SpecAnswer);
                return Ok(true);
            }
            // The counter is spent in the same transaction as this ask.  A
            // restart therefore waits on this exact request instead of opening
            // another iteration or asking the parent twice.
            return Ok(false);
        }
        let parked = ports
            .store()
            .park_spec_rounds_pending(&ParkSpecRoundsInput {
                campaign_id: campaign.campaign_id.clone(),
                expected_generation: campaign.lease_generation,
                expected_phase_epoch: snapshot.consult.phase_epoch,
                reason: SpecHoldingReason::RoundsDeferredToLaterSlice,
                now: now_ms(),
            })?;
        Ok(parked == MutationOutcome::Applied)
    }
}

pub fn spec_size_classification(bytes: usize) -> (&'static str, &'static str) {
    if bytes <= SPEC_DRAFT_MAX_BYTES / 3 {
        ("small", "r1")
    } else if bytes <= (SPEC_DRAFT_MAX_BYTES * 2) / 3 {
        ("medium", "r2")
    } else {
        ("large", "r3")
    }
}

#[derive(Debug, Clone)]
pub struct ValidatedSpecDraft {
    pub path: String,
    pub digest: String,
    pub bytes: Vec<u8>,
    pub sections: BTreeMap<String, String>,
    pub open_questions: Vec<String>,
    /// Optional front-matter `rounds_cap: N` (1..=8; out of range is refused at parse and promote).
    /// Part of the reviewed document so panels and the ledger see the headroom
    /// a surface was granted; absent means the schema default cap.
    pub rounds_cap: Option<i64>,
    /// Optional Git ref checked before the work graph is created, then resolved again
    /// for each slice worktree so later slices include commits merged in the meantime.
    pub integration_ref: Option<String>,
    /// Optional front-matter `root: /abs/path`: another registered root of the
    /// caller's project for the campaign to run in. Absent means the caller's
    /// directory. The fire admits it and records it in the consult's resolved
    /// scope; nothing after the fire reads this field.
    pub root: Option<String>,
    pub includes: Vec<String>,
    pub evidence_excludes: Vec<String>,
    pub append_only_files: Vec<String>,
    /// Front-matter `read_only` paths: code the spec cites as context that no
    /// slice may fence. Shape-checked here; existence is checked at fire.
    pub read_only: Vec<String>,
    pub fence_units: Option<usize>,
    pub validation_only: bool,
    pub mint: SpecMintPolicy,
    pub slice_demand: prefrontal_core::work_graph::types::SliceWorkerDemand,
    /// Author's own answer to "does this draft defer content it owns, that its
    /// acceptance criteria assert against?" Only the author knows which artifacts
    /// their draft owns, so this is ground truth that cannot be inferred from
    /// findings: a scorer reading round output cannot tell a draft that deferred
    /// its own load-bearing content from one honestly naming another team's
    /// dependency, and both classes are dense with absence language. Recorded to
    /// be correlated against outcomes, never to gate a fire.
    pub deferral: Option<SpecDraftDeferral>,
}

/// A draft's self-declared deferral of content it owns.
///
/// The load-bearing field is `acceptance_depends_on_it`: a deferred artifact that
/// nothing asserts against is harmless, while one the criteria assert against
/// makes those criteria vacuous BY CONSTRUCTION (unfalsifiable, not merely thin),
/// which no number of review rounds can close, because closing it requires the
/// author to write the missing content.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SpecDraftDeferral {
    /// Which artifact the draft defers. Kept alongside the booleans so the size
    /// and centrality of a deferral can be tested later; a bare boolean makes
    /// that unanswerable after the fact.
    pub(super) artifact: String,
    pub(super) acceptance_depends_on_it: bool,
}

/// Whether the root draft file, as it stands on disk, declares `validation_only`,
/// read with the parsers that read it at the fire.
/// Read at refire assembly so an owner can turn a running lineage rounds-only by
/// editing the root draft; a missing or unreadable file reads as not declared.
pub fn root_draft_declares_validation_only(root_campaign: &CampaignRecord) -> bool {
    let Some(path) = root_campaign.spec_draft_path.as_deref() else {
        return false;
    };
    let Ok(text) = std::fs::read_to_string(prefrontal_core::stored_path::resolve_stored_path(path))
    else {
        return false;
    };
    parse_spec_draft_front_matter(&text)
        .filter(|front_matter| front_matter.closed)
        .and_then(|front_matter| {
            front_matter
                .fields
                .get("validation_only")
                .and_then(|value| parse_validation_only(value).ok())
        })
        .unwrap_or(false)
}

pub fn normalize_spec_include_path(value: &str) -> Result<String, String> {
    let normalized = value
        .trim()
        .trim_matches(|ch| ch == '"' || ch == '\'')
        .replace('\\', "/");
    let path = Path::new(&normalized);
    if normalized.is_empty()
        || path.components().any(|component| {
            matches!(component, std::path::Component::ParentDir)
                || (matches!(component, std::path::Component::Prefix(_)) && !path.is_absolute())
        })
    {
        return Err(format!(
            "front matter include {value:?} must be a repository-relative or absolute path without parent traversal"
        ));
    }
    Ok(normalized.trim_start_matches("./").to_string())
}

/// The `evidence.include` list a spec draft's front matter declares, or `None`
/// when it declares none.
///
/// Relative files and directories resolve against the campaign's root. Absolute
/// paths are admitted separately at submission against the registered workspace
/// projects. Both forms are frozen as evidence even when Git ignores them.
/// Three spellings are accepted:
///
/// ```yaml
/// evidence:
///   include:
///     - docs/design.md
/// evidence: { include: [docs/design.md, reference/] }
/// evidence: { include: [docs/design.md], exclude: [archive/] }
/// includes: [docs/design.md]   # the older spelling of the same list
/// ```
///
/// `front_matter` is the text between the draft's `---` delimiters. A refire
/// rulings file's front matter is read by [`spec_ruling_front_matter_evidence`],
/// which accepts the same forms plus `replace:`.
pub fn spec_front_matter_evidence_includes(
    front_matter: &str,
) -> Result<Option<Vec<String>>, Vec<String>> {
    parse_front_matter_evidence(front_matter, false).map(|evidence| {
        evidence.and_then(|evidence| evidence.include_declared.then_some(evidence.include))
    })
}

/// The `evidence:` field of a refire rulings file's front matter.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpecRulingEvidence {
    /// The entries the rulings file lists, normalized like a draft's.
    pub include: Vec<String>,
    /// `true` when the rulings ask for `include` to replace the list the
    /// refire would otherwise inherit; `false` when the entries are added to it.
    pub replace: bool,
}

struct ParsedFrontMatterEvidence {
    include: Vec<String>,
    replace: bool,
    exclude: Vec<String>,
    include_declared: bool,
}

/// The evidence list a refire rulings file's front matter declares, or `None`
/// when it declares none. It accepts every draft spelling, and `evidence:` may
/// also carry `replace: true` or `replace: false`:
///
/// ```yaml
/// evidence: { replace: true, include: [docs/design.md] }
/// evidence:
///   replace: true
///   include: []          # with replace: true, clears the inherited list
/// ```
///
/// Without `replace: true` the entries are added to the inherited list.
/// `replace: true` must come with an `include:` list, so clearing the list is
/// always written out as `include: []`.
pub fn spec_ruling_front_matter_evidence(
    front_matter: &str,
) -> Result<Option<SpecRulingEvidence>, Vec<String>> {
    parse_front_matter_evidence(front_matter, true).map(|evidence| {
        evidence.map(|evidence| SpecRulingEvidence {
            include: evidence.include,
            replace: evidence.replace,
        })
    })
}

/// Shared parser for draft and rulings front matter. `allow_replace` admits the
/// rulings-only `replace:` field; a draft refuses it as an unknown field.
fn parse_front_matter_evidence(
    front_matter: &str,
    allow_replace: bool,
) -> Result<Option<ParsedFrontMatterEvidence>, Vec<String>> {
    // A top-level field line: not indented, not a list item or comment, and a
    // `key:` whose key is an identifier. Every other line after `evidence:`
    // belongs to its block.
    fn top_level_field(line: &str) -> Option<(&str, &str)> {
        if line.starts_with(' ') || line.starts_with('\t') {
            return None;
        }
        let trimmed = line.trim();
        if trimmed.starts_with('-') || trimmed.starts_with('#') {
            return None;
        }
        let (key, raw) = trimmed.split_once(':')?;
        let key = key.trim();
        (!key.is_empty()
            && key
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_'))
        .then_some((key, raw.trim()))
    }
    fn push_flow_list(
        raw: &str,
        field: &str,
        paths: &mut Vec<String>,
        violations: &mut Vec<String>,
    ) {
        let raw = raw.trim();
        let Some(inner) = raw
            .strip_prefix('[')
            .and_then(|rest| rest.strip_suffix(']'))
        else {
            violations.push(format!(
                "front matter {field} must be a YAML list of evidence paths"
            ));
            return;
        };
        if inner.trim().is_empty() {
            return;
        }
        for item in inner.split(',') {
            match normalize_spec_include_path(item) {
                Ok(path) => paths.push(path),
                Err(error) => violations.push(error),
            }
        }
    }

    /// Split a flow mapping's inside (`replace: true, include: [a, b]`) at the
    /// commas between its fields, leaving commas inside a list or a quoted
    /// string alone.
    fn flow_mapping_fields(inner: &str) -> Vec<&str> {
        let mut fields = Vec::new();
        let mut depth = 0usize;
        let mut quote = None;
        let mut start = 0;
        for (offset, ch) in inner.char_indices() {
            match (quote, ch) {
                (Some(open), _) if ch == open => quote = None,
                (Some(_), _) => {}
                (None, '"' | '\'') => quote = Some(ch),
                (None, '[' | '{') => depth += 1,
                (None, ']' | '}') => depth = depth.saturating_sub(1),
                (None, ',') if depth == 0 => {
                    fields.push(&inner[start..offset]);
                    start = offset + 1;
                }
                _ => {}
            }
        }
        fields.push(&inner[start..]);
        fields
    }
    fn set_replace(value: &str, replace: &mut Option<bool>, violations: &mut Vec<String>) {
        if replace.is_some() {
            violations
                .push("front matter evidence sets replace more than once; keep one".to_string());
        }
        match value.trim() {
            "true" | "True" | "TRUE" => *replace = Some(true),
            "false" | "False" | "FALSE" => *replace = Some(false),
            other => violations.push(format!(
                "front matter evidence.replace must be true or false, got {other:?}"
            )),
        }
    }

    let lines = front_matter.lines().collect::<Vec<_>>();
    let mut declarations = 0usize;
    let mut paths = Vec::new();
    let mut violations = Vec::new();
    let mut replace = None;
    let mut include_declared = false;
    let mut excludes = Vec::new();
    let mut exclude_declared = false;
    let mut index = 0;
    while index < lines.len() {
        let Some((key, raw)) = top_level_field(lines[index]) else {
            index += 1;
            continue;
        };
        index += 1;
        if key != "evidence" && key != "includes" {
            continue;
        }
        declarations += 1;
        let block_start = index;
        while index < lines.len() && top_level_field(lines[index]).is_none() {
            index += 1;
        }
        let block = lines[block_start..index]
            .iter()
            .map(|line| line.trim())
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .collect::<Vec<_>>();
        if !raw.is_empty() && !block.is_empty() {
            violations.push(format!(
                "front matter {key} mixes an inline value with the lines under it"
            ));
        }
        if key == "includes" {
            include_declared = true;
            if !raw.is_empty() {
                push_flow_list(raw, "includes", &mut paths, &mut violations);
            }
            for line in block {
                match line.strip_prefix('-') {
                    Some(item) => match normalize_spec_include_path(item) {
                        Ok(path) => paths.push(path),
                        Err(error) => violations.push(error),
                    },
                    None => violations.push("includes list item is missing a bullet".to_string()),
                }
            }
            continue;
        }
        if !raw.is_empty() {
            match raw.strip_prefix('{').and_then(|rest| rest.strip_suffix('}')).map(str::trim) {
                None => violations.push(
                    "front matter evidence must be a mapping with an include list, like `evidence: { include: [docs/design.md] }`"
                        .to_string(),
                ),
                Some("") => {}
                Some(inner) => {
                    for field_text in flow_mapping_fields(inner) {
                        match field_text.split_once(':') {
                            Some((field, list)) if field.trim() == "include" => {
                                include_declared = true;
                                push_flow_list(list, "evidence.include", &mut paths, &mut violations)
                            }
                            Some((field, value)) if allow_replace && field.trim() == "replace" => {
                                set_replace(value, &mut replace, &mut violations)
                            }
                            Some((field, list)) if !allow_replace && field.trim() == "exclude" => {
                                if std::mem::replace(&mut exclude_declared, true) {
                                    violations.push("duplicate front matter evidence.exclude".to_string());
                                }
                                push_flow_list(list, "evidence.exclude", &mut excludes, &mut violations);
                            }
                            _ if allow_replace => violations.push(format!(
                                "front matter evidence accepts only include and replace, got {inner:?}"
                            )),
                            _ => violations.push(format!(
                                "front matter evidence accepts only include and exclude lists, got {inner:?}"
                            )),
                        }
                    }
                }
            }
        }
        enum EvidenceList {
            Include,
            Exclude,
        }
        let mut under_list = None;
        for line in block {
            if let Some(item) = line.strip_prefix('-') {
                if let Some(list) = match under_list {
                    Some(EvidenceList::Include) => Some(&mut paths),
                    Some(EvidenceList::Exclude) => Some(&mut excludes),
                    None => None,
                } {
                    match normalize_spec_include_path(item) {
                        Ok(path) => list.push(path),
                        Err(error) => violations.push(error),
                    }
                } else {
                    violations.push(format!(
                        "front matter evidence list item {line:?} is not under include: or exclude:"
                    ));
                }
            } else if let Some(rest) = line.strip_prefix("include:") {
                include_declared = true;
                if rest.trim().is_empty() {
                    under_list = Some(EvidenceList::Include);
                } else {
                    under_list = None;
                    push_flow_list(rest, "evidence.include", &mut paths, &mut violations);
                }
            } else if let Some(rest) = line.strip_prefix("exclude:").filter(|_| !allow_replace) {
                if std::mem::replace(&mut exclude_declared, true) {
                    violations.push("duplicate front matter evidence.exclude".to_string());
                }
                if rest.trim().is_empty() {
                    under_list = Some(EvidenceList::Exclude);
                } else {
                    under_list = None;
                    push_flow_list(rest, "evidence.exclude", &mut excludes, &mut violations);
                }
            } else if let Some(rest) = line.strip_prefix("replace:").filter(|_| allow_replace) {
                under_list = None;
                set_replace(rest, &mut replace, &mut violations);
            } else if allow_replace {
                violations.push(format!(
                    "front matter evidence accepts only include and replace, got {line:?}"
                ));
            } else {
                violations.push(format!(
                    "front matter evidence accepts only include and exclude lists, got {line:?}"
                ));
            }
        }
    }
    if declarations > 1 {
        violations.push(
            "front matter declares evidence.include more than once (`includes:` is an older spelling of `evidence: { include: [...] }`); keep one"
                .to_string(),
        );
    }
    if replace == Some(true) && !include_declared {
        violations.push(
            "front matter evidence.replace: true needs an include list; write `include: []` to clear the inherited list"
                .to_string(),
        );
    }
    excludes.retain_mut(|path| {
        let Some(normalized) = crate::spec::evidence_paths::relative_path(Path::new(path))
            .filter(|path| !path.contains(['*', '?', '"', '\'', '\0']))
        else {
            violations.push(format!("front matter evidence.exclude {path:?} isn't a folder path inside the repository; write a relative folder such as `crates_old/`, without `..`, a leading `/` or wildcards"));
            return false;
        };
        *path = normalized;
        true
    });
    if !violations.is_empty() {
        return Err(violations);
    }
    Ok((declarations > 0).then(|| ParsedFrontMatterEvidence {
        include: paths,
        replace: replace.unwrap_or(false),
        exclude: excludes,
        include_declared,
    }))
}

/// The text between a Markdown file's opening and closing `---` lines, and the
/// text after it. `None` when the file does not open with front matter.
pub fn split_front_matter(text: &str) -> Option<(&str, &str)> {
    let rest = text
        .strip_prefix("---\n")
        .or_else(|| text.strip_prefix("---\r\n"))?;
    if let Some(body) = rest.strip_prefix("---") {
        return Some(("", body.trim_start_matches(['\r', '\n'])));
    }
    let (front, body) = rest.split_once("\n---")?;
    let body = body.split_once('\n').map_or("", |(closing_rest, body)| {
        if closing_rest.trim().is_empty() {
            body
        } else {
            ""
        }
    });
    Some((front, body))
}

/// The owner's original intent can name local files the reviewed spec no longer
/// mentions. Read it from the stored draft rather than from the editable source.
pub fn spec_draft_intent_context(bytes: &[u8]) -> Vec<String> {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Vec::new();
    };
    let (front, body) = split_front_matter(text).unwrap_or(("", text));
    let front_intent = front.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        (key.trim_end() == "intent").then(|| value.trim().to_string())
    });
    let (mut sections, _) = spec_document_sections_from_draft(body, &BTreeMap::new(), "");
    sections
        .remove("intent")
        .into_iter()
        .chain(front_intent)
        .collect()
}

/// The evidence list the root draft file declares as it stands on disk. Only a
/// source campaign with no stored draft snapshot falls back to this.
pub fn root_draft_declared_includes(root_campaign: &CampaignRecord) -> Vec<String> {
    let Some(path) = root_campaign.spec_draft_path.as_deref() else {
        return Vec::new();
    };
    let Ok(text) = std::fs::read_to_string(prefrontal_core::stored_path::resolve_stored_path(path))
    else {
        return Vec::new();
    };
    split_front_matter(&text)
        .and_then(|(front, _)| spec_front_matter_evidence_includes(front).ok().flatten())
        .unwrap_or_default()
}

/// The heading refire assembly writes for accumulated chair supply. Named so
/// the budget can exempt it: the section is pipeline-generated and grows with
/// rulings, so counting it against the owner budget makes a parked campaign
/// permanently unresumable once draft + rulings cross the ceiling - reducing
/// the draft cannot reduce a section the owner does not author.

/// The byte budget `section` gets in this round's merge, derived from the fold
/// as it stood when the merge began. `None` for the refire rulings section,
/// which the fold ceiling does not count either.
pub fn spec_merge_section_byte_budget(
    sections: &BTreeMap<String, String>,
    section: &str,
) -> Option<usize> {
    if spec_section_key(section) == SPEC_REFIRE_RULINGS_SECTION {
        return None;
    }
    Some(spec_section_byte_budget(
        &spec_counted_section_sizes(sections),
        &spec_section_key(section),
        SPEC_DRAFT_MAX_BYTES,
    ))
}

/// The budget a section the fold does not contain yet gets in this round.
pub fn spec_merge_new_section_byte_budget(sections: &BTreeMap<String, String>) -> usize {
    // Section headings are never empty, so the empty key names no section.
    spec_section_byte_budget(
        &spec_counted_section_sizes(sections),
        "",
        SPEC_DRAFT_MAX_BYTES,
    )
}

/// Current byte sizes of the sections the fold ceiling counts, keyed by the
/// canonical section id so an emitted heading spelled differently from the
/// stored key still finds its size.
pub fn spec_counted_section_sizes(sections: &BTreeMap<String, String>) -> BTreeMap<String, usize> {
    sections
        .iter()
        .map(|(name, body)| (spec_section_key(name), body.len()))
        .filter(|(key, _)| key != SPEC_REFIRE_RULINGS_SECTION)
        .collect()
}

pub fn enforce_spec_draft_size(
    bytes: &[u8],
    section_breakdown: &[(String, usize)],
) -> Result<(), ManagerOpError> {
    let exempt: usize = section_breakdown
        .iter()
        .filter(|(name, _)| spec_section_key(name) == SPEC_REFIRE_RULINGS_SECTION)
        .map(|(_, bytes)| *bytes)
        .sum();
    let effective = bytes.len().saturating_sub(exempt);
    if effective > SPEC_DRAFT_MAX_BYTES {
        return Err(ManagerOpError::spec_draft_too_large(
            bytes.len(),
            section_breakdown,
        ));
    }
    Ok(())
}

/// Best-effort section sizes for an oversized direct fire. Front matter is
/// skipped the same way the real parse skips it; a draft too malformed to
/// split yields an empty breakdown and the refusal stays size-only.
pub fn spec_direct_fire_section_breakdown(bytes: &[u8]) -> Vec<(String, usize)> {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Vec::new();
    };
    // Skip a closed leading front-matter block the same way the real parse
    // consumes it; an unclosed or absent block leaves the whole text as body.
    let body = text
        .strip_prefix("---\n")
        .and_then(|rest| rest.split_once("\n---"))
        .map(|(_, body)| body)
        .unwrap_or(text);
    let (sections, _) = spec_document_sections_from_draft(body, &BTreeMap::new(), "");
    sections
        .into_iter()
        .map(|(section, content)| (section, content.len()))
        .collect()
}

/// Report the source-section bodies that make an assembled refire too large. The chair-rulings
/// body is included because it is appended as a real Markdown section during assembly.
pub fn spec_refire_section_byte_breakdown(
    document: &SpecDocument,
    rulings: Option<&str>,
) -> Vec<(String, usize)> {
    let mut sections = document
        .sections
        .iter()
        .filter(|(section, _)| spec_section_key(section) != SPEC_REFIRE_RULINGS_SECTION)
        .map(|(section, text)| (spec_section_key(section), text.len()))
        .collect::<Vec<_>>();
    if let Some(rulings) = rulings {
        let body = format!(
            "The following chair rulings are normative and override conflicting earlier text.\n\n{}",
            rulings.trim_end()
        );
        sections.push((SPEC_REFIRE_RULINGS_SECTION.to_string(), body.len()));
    }
    sections
}

pub fn validate_spec_draft(
    caller_directory: &str,
    reference: &str,
    expected_digest: Option<&str>,
) -> Result<ValidatedSpecDraft, String> {
    validate_spec_draft_with_section_gate(caller_directory, reference, expected_digest, false)
}

pub fn validate_spec_draft_shape(
    caller_directory: &str,
    reference: &str,
    expected_digest: Option<&str>,
) -> Result<ValidatedSpecDraft, String> {
    validate_spec_draft_with_section_gate(caller_directory, reference, expected_digest, true)
}

pub fn validate_spec_draft_with_section_gate(
    caller_directory: &str,
    reference: &str,
    expected_digest: Option<&str>,
    require_sections: bool,
) -> Result<ValidatedSpecDraft, String> {
    let (path, bytes) = read_spec_draft_under_caller(caller_directory, &[], reference)?;
    validate_spec_draft_snapshot_with_section_gate(path, bytes, expected_digest, require_sections)
}

/// Validate a caller-supplied draft before minting a consult so an oversized fire cannot
/// enter the asynchronous classifier path.
pub fn validate_spec_draft_for_fire(
    caller_directory: &str,
    reference: &str,
    expected_digest: Option<&str>,
    require_sections: bool,
) -> Result<ValidatedSpecDraft, ManagerOpError> {
    let (path, bytes) = read_spec_draft_under_caller(caller_directory, &[], reference)
        .map_err(ManagerOpError::draft_invalid)?;
    validate_spec_draft_snapshot_for_fire(path, bytes, expected_digest, require_sections)
}

pub fn validate_spec_draft_snapshot_for_fire(
    path: PathBuf,
    bytes: Vec<u8>,
    expected_digest: Option<&str>,
    require_sections: bool,
) -> Result<ValidatedSpecDraft, ManagerOpError> {
    validate_spec_draft_snapshot_for_fire_with_known_sections(
        path,
        bytes,
        expected_digest,
        require_sections,
        &spec_draft_known_section_names(std::iter::empty()),
    )
}

pub fn validate_spec_draft_snapshot_for_fire_with_known_sections(
    path: PathBuf,
    bytes: Vec<u8>,
    expected_digest: Option<&str>,
    require_sections: bool,
    known_sections: &BTreeSet<String>,
) -> Result<ValidatedSpecDraft, ManagerOpError> {
    // Direct fires get the same how-to-split breakdown refires do. Best-effort:
    // an oversized draft may also be malformed, and the size refusal must not
    // depend on the section grammar parsing - absent sections refuse plain.
    let breakdown = if bytes.len() > SPEC_DRAFT_MAX_BYTES {
        spec_direct_fire_section_breakdown(&bytes)
    } else {
        Vec::new()
    };
    enforce_spec_draft_size(&bytes, &breakdown)?;
    let draft = validate_spec_draft_snapshot_with_section_gate_and_known_sections(
        path,
        bytes,
        expected_digest,
        require_sections,
        known_sections,
    )
    .map_err(ManagerOpError::draft_invalid)?;
    let live_questions = draft
        .open_questions
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            open_question_item_live_reason(item).map(|reason| (index + 1, item, reason))
        })
        .collect::<Vec<_>>();
    if !live_questions.is_empty() {
        let mut detail = format!(
            "open_questions contains {} live question item(s); resolve questions with your user first, then fire",
            live_questions.len()
        );
        for (number, item, reason) in live_questions.iter().take(10) {
            let first_line = item.lines().next().unwrap_or_default();
            let preview = if first_line.chars().count() > 80 {
                format!("{}...", first_line.chars().take(77).collect::<String>())
            } else {
                first_line.to_string()
            };
            detail.push_str(&format!("\n  - {}", reason.describe(*number, &preview)));
        }
        if live_questions.len() > 10 {
            detail.push_str(&format!(
                "\n  {} more live question item(s) not shown.",
                live_questions.len() - 10
            ));
        }
        // The how-to-answer hint only fits items that lack a decision. A deferring
        // item already has its lines, and its own entry says what to rewrite.
        if live_questions
            .iter()
            .any(|(_, _, reason)| matches!(reason, OpenQuestionLiveReason::Unresolved(_)))
        {
            detail.push_str(
                "\nResolve each item with a nonempty answer: or ruling: line under its question bullet (indented or unindented); pending, tbd, unknown, unresolved, open, none, n/a, and ? do not resolve it. For example:\n```markdown\n## Open questions\n- Should X do Y?\n  answer: Yes, because Z.\n```",
            );
        }
        return Err(ManagerOpError::draft_invalid(
            format_spec_draft_shape_refusal(&[detail]),
        ));
    }
    if let Some(refusal) = spec_fire_citation_refusal(&draft.bytes) {
        return Err(ManagerOpError::draft_invalid(refusal));
    }
    Ok(draft)
}

/// The mint fence's own citation scan, run on a draft at fire before any model
/// call. A wildcard citation the fold would carry through paid review rounds
/// only to park mint on the same refusal is refused here instead, with the
/// mint check's code and the offending citation named. There is no slice plan
/// yet, so no directory carries a fence: the scan runs with no fenced
/// directories, and only front-matter-excluded body text is evidence (the mint
/// check likewise reads sections, never front matter).
pub fn spec_fire_citation_refusal(draft_bytes: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(draft_bytes).ok()?;
    let body = split_front_matter(text).map_or(text, |(_, body)| body);
    folded_spec_path_citations_with_directory_fences(body, &BTreeSet::new()).err()
}

/// Scan the text a ruling contributes to the fold, not the JSON that carries it.
/// A successor has no slice plan yet, but its mechanical edits will normalize
/// recursive directory aliases before writing those edits into the fold.
pub fn spec_refire_rulings_citation_refusal(supplied_items: &[SpecRulingItem]) -> Option<String> {
    let directory_fences = BTreeSet::new();
    let mut sections = BTreeSet::new();
    let mut paths = BTreeSet::new();
    let mut scan = |text: &str, section: Option<&str>| {
        for (section, path, _) in
            scan_spec_path_citations(text, &directory_fences, section).wildcards
        {
            sections.insert(format!("{section:?}"));
            paths.insert(format!("{path:?}"));
        }
    };
    for item in supplied_items {
        let mut prose = item.text.clone();
        if spec_plain_section_replace(item).is_some() {
            strip_plain_replacement_old_span(item, &mut prose);
        } else if let (None, Ok((edits, _))) = (
            spec_plain_section_append(item),
            spec_fenced_ruling_parts(item),
        ) {
            for edit in edits {
                let text = match &edit.operation {
                    SpecSectionEditOperation::Append(text)
                    | SpecSectionEditOperation::Replace(text)
                    | SpecSectionEditOperation::ReplaceSpan { new: text, .. } => text,
                };
                scan(text, Some(&edit.section));
                prose = prose.replacen(&edit.fence, "\n", 1);
            }
        }
        scan(&prose, None);
    }
    if paths.is_empty() {
        return None;
    }
    let label = if sections.len() == 1 {
        "section"
    } else {
        "sections"
    };
    let sections = sections.into_iter().collect::<Vec<_>>().join(", ");
    let paths = paths.into_iter().collect::<Vec<_>>().join(", ");
    Some(format!("{CITATION_IS_DIRECTORY}: {label} {sections}: cite concrete files, or a directory as dir/ (dir/** is fine), instead of these wildcards: {paths}"))
}

// A removed span is a lookup key, not text the ruling inserts into the fold.
// Keep the rest of the ruling so citations in its title and new span are checked.
fn strip_plain_replacement_old_span(item: &SpecRulingItem, text: &mut String) {
    let command = spec_plain_section_ruling_text(item);
    let (_, body) = command
        .split_once(':')
        .expect("parsed replacement has a section separator");
    let body = body.strip_prefix(' ').unwrap_or(body);
    let (_, rest) = spec_backtick_span(body).expect("parsed replacement has an old span");
    text.replace_range(
        item.text.len() - body.len()..item.text.len() - rest.len(),
        "",
    );
}

pub fn read_spec_draft_under_caller(
    caller_directory: &str,
    registered_folders: &[String],
    reference: &str,
) -> Result<(PathBuf, Vec<u8>), String> {
    read_spec_file_under_caller(caller_directory, registered_folders, reference).map_err(|error| {
        let violation = match error {
            SpecCallerFileError::CallerUnavailable(error) => {
                format!("caller directory is unavailable: {error}")
            }
            SpecCallerFileError::Unresolved { joined, error, translated: true } => {
                // Name both paths when the old folder was translated by the rename.
                format!(
                    "draft file does not exist at {} ({error}); `.cortexkit/alfonso/` paths resolve to `.cortexkit/prefrontal/` since the rename, so write drafts under `.cortexkit/prefrontal/drafts/`",
                    joined.display()
                )
            }
            SpecCallerFileError::Unresolved { joined, error, translated: false } => {
                format!("draft file does not exist at {}: {error}", joined.display())
            }
            SpecCallerFileError::OutsideProject(folders) => {
                format!("the draft must be in one of this project's folders: {folders}")
            }
            SpecCallerFileError::Unreadable(error) => format!("draft file cannot be read: {error}"),
        };
        format_spec_draft_shape_refusal(&[violation])
    })
}

pub(super) enum SpecCallerFileError {
    CallerUnavailable(std::io::Error),
    Unresolved {
        joined: PathBuf,
        error: std::io::Error,
        translated: bool,
    },
    OutsideProject(String),
    Unreadable(std::io::Error),
}

pub(super) fn read_spec_file_under_caller(
    caller_directory: &str,
    registered_folders: &[String],
    reference: &str,
) -> Result<(PathBuf, Vec<u8>), SpecCallerFileError> {
    use prefrontal_process::{path_starts_with, paths_equal, strip_windows_verbatim_prefix};

    let caller =
        canonical_spec_caller(caller_directory).map_err(SpecCallerFileError::CallerUnavailable)?;
    let translated = prefrontal_core::stored_path::resolve_stored_path(reference);
    let candidate = translated.as_path();
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        caller.join(candidate)
    };
    let path = std::fs::canonicalize(&joined).map_err(|error| SpecCallerFileError::Unresolved {
        joined,
        error,
        translated: translated.as_path() != std::path::Path::new(reference),
    })?;
    if !path_starts_with(&path, &caller) {
        // The registry supplies canonical folder paths. Resolving those paths
        // again could let a replaced folder's new symlink expand the boundary.
        let folders: BTreeSet<&Path> = registered_folders
            .iter()
            .map(Path::new)
            .filter(|folder| folder.is_absolute() && !paths_equal(folder, &caller))
            .collect();
        if !folders.iter().any(|folder| path_starts_with(&path, folder)) {
            let listed = std::iter::once(caller.as_path())
                .chain(folders)
                .map(|folder| strip_windows_verbatim_prefix(folder).display().to_string())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(SpecCallerFileError::OutsideProject(listed));
        }
    }
    let bytes = std::fs::read(&path).map_err(SpecCallerFileError::Unreadable)?;
    Ok((path, bytes))
}

fn canonical_spec_caller(caller_directory: &str) -> std::io::Result<PathBuf> {
    std::fs::canonicalize(prefrontal_core::stored_path::resolve_stored_path(
        caller_directory,
    ))
}

pub fn validate_spec_draft_snapshot_with_section_gate(
    path: PathBuf,
    bytes: Vec<u8>,
    expected_digest: Option<&str>,
    require_sections: bool,
) -> Result<ValidatedSpecDraft, String> {
    validate_spec_draft_snapshot_with_section_gate_and_known_sections(
        path,
        bytes,
        expected_digest,
        require_sections,
        &spec_draft_known_section_names(std::iter::empty()),
    )
}

/// A draft's front matter as written, before its values are checked.
struct SpecDraftFrontMatter<'a> {
    fields: BTreeMap<String, String>,
    questions: Vec<String>,
    /// Every line between the delimiters, for the parsers that read whole blocks.
    lines: Vec<&'a str>,
    closed: bool,
    /// The text after the closing delimiter; empty when there is none.
    body: String,
    violations: Vec<String>,
}

/// Read the front matter a draft opens with, or `None` when it opens without
/// one. A fire and a refire both read `validation_only` through this function,
/// so that a refire can't drop a restriction the fire accepted.
fn parse_spec_draft_front_matter(text: &str) -> Option<SpecDraftFrontMatter<'_>> {
    let mut lines = text.lines();
    if lines.next() != Some("---") {
        return None;
    }
    let mut violations = Vec::new();
    let mut fields = BTreeMap::<String, String>::new();
    let mut questions = Vec::new();
    let mut front_matter_lines = Vec::<&str>::new();
    let mut current_list = None::<String>;
    let mut current_open_question = None::<String>;
    let mut current_open_question_indent = 0;
    let mut closed = false;
    for line in &mut lines {
        if line.trim() != "---" {
            front_matter_lines.push(line);
        }
        if line.trim() == "---" {
            if let Some(question) = current_open_question.take() {
                questions.push(question);
            }
            closed = true;
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some(list) = current_list.as_deref() {
            if let Some(item) = trimmed.strip_prefix('-').map(str::trim) {
                match list {
                    "open_questions" => {
                        let indent = line.len() - line.trim_start().len();
                        if indent > current_open_question_indent {
                            if let Some(question) = current_open_question.as_mut() {
                                question.push('\n');
                                question.push_str(trimmed);
                                continue;
                            }
                        }
                        if let Some(previous) = current_open_question.take() {
                            questions.push(previous);
                        }
                        if !item.is_empty() {
                            current_open_question = Some(item.to_string());
                            current_open_question_indent = indent;
                        }
                    }
                    // Parsed as a whole by spec_front_matter_evidence_includes.
                    "evidence" => {}
                    _ => unreachable!("front matter list vocabulary is closed"),
                }
                continue;
            }
            let starts_new_field = !line.starts_with(' ')
                && !line.starts_with('\t')
                && trimmed.split_once(':').is_some_and(|(key, _)| {
                    !key.is_empty()
                        && key
                            .chars()
                            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
                });
            if !starts_new_field {
                if list == "open_questions" {
                    if let Some(question) = current_open_question.as_mut() {
                        question.push('\n');
                        question.push_str(trimmed);
                    } else {
                        violations.push("open_questions list item is missing a bullet".to_string());
                    }
                }
                // Any other line belongs to an `evidence:` or `includes:` block,
                // which spec_front_matter_evidence_includes parses and checks.
                continue;
            }
            if let Some(question) = current_open_question.take() {
                questions.push(question);
            }
            current_list = None;
        }
        let Some((key, raw)) = trimmed.split_once(':') else {
            violations.push(format!("front matter line is not key: value: {trimmed}"));
            current_list = None;
            continue;
        };
        let key = key.trim();
        let raw_value = raw.trim();
        let value = raw_value.trim_matches(|ch| ch == '"' || ch == '\'');
        if key.is_empty() {
            violations.push("front matter contains an empty key".to_string());
            current_list = None;
            continue;
        }
        // The key set is closed so a misspelled `evidence:` refuses instead of
        // silently carrying nothing. `date`, `rigor_proposed`, `resolution`, and
        // `foundation` are informational keys every scaffolded draft carries and
        // the refire assembler emits; they are admitted and never read.
        if !matches!(
            key,
            "title"
                | "status"
                | "date"
                | "rigor_proposed"
                | "resolution"
                | "foundation"
                | "intent"
                | "rounds_cap"
                | "refired_from"
                | "integration_ref"
                | "root"
                | "validation_only"
                | "mint"
                | "model"
                | "iq"
                | "eq"
                | "open_questions"
                | "evidence"
                | "includes"
                | "append_only_files"
                | "read_only"
                | "fence_units"
                | "deferred_own_artifact"
                | "acceptance_depends_on_deferred"
        ) {
            violations.push(format!("front matter contains unknown key {key:?}"));
        }
        if key == "open_questions" && value.is_empty() {
            current_list = Some(key.to_string());
            continue;
        }
        // `evidence:` (and its older spelling `includes:`) is parsed from the
        // collected front matter after this loop; here its block lines are only
        // skipped so they are not read as fields.
        if matches!(key, "evidence" | "includes") {
            if value.is_empty() {
                current_list = Some("evidence".to_string());
            }
            continue;
        }
        if key == "open_questions" {
            if value != "[]" {
                questions.extend(
                    value
                        .trim_matches(['[', ']'])
                        .split(',')
                        .map(str::trim)
                        .filter(|item| !item.is_empty())
                        .map(str::to_string),
                );
            }
            continue;
        }
        // Decode the escaped backslashes in generated refire drafts before
        // checking whether the Windows drive or UNC path is absolute.
        #[cfg(windows)]
        if key == "root" {
            let decoded = serde_json::from_str::<String>(raw_value)
                .ok()
                .filter(|root| !root.chars().any(char::is_control));
            fields.insert(
                key.to_string(),
                decoded.unwrap_or_else(|| value.to_string()),
            );
            continue;
        }
        let value = if key == "fence_units" {
            raw_value
        } else {
            value
        };
        let previous = fields.insert(key.to_string(), value.to_string());
        if key == "fence_units" && previous.is_some() {
            violations.push("duplicate front matter fence_units".to_string());
        }
    }
    Some(SpecDraftFrontMatter {
        fields,
        questions,
        lines: front_matter_lines,
        closed,
        body: lines.collect::<Vec<_>>().join("\n"),
        violations,
    })
}

pub fn validate_spec_draft_snapshot_with_section_gate_and_known_sections(
    path: PathBuf,
    bytes: Vec<u8>,
    expected_digest: Option<&str>,
    require_sections: bool,
    known_sections: &BTreeSet<String>,
) -> Result<ValidatedSpecDraft, String> {
    let refuse = |violation: String| format_spec_draft_shape_refusal(&[violation]);
    let digest = sha256_bytes(&bytes);
    if expected_digest.is_some_and(|expected| expected != digest) {
        return Err(refuse(
            "draft bytes changed since classification".to_string(),
        ));
    }
    let text = std::str::from_utf8(&bytes)
        .map_err(|error| refuse(format!("draft is not UTF-8: {error}")))?;

    let mut violations = Vec::new();
    let mut fields = BTreeMap::<String, String>::new();
    let mut front_matter_questions = Vec::new();
    let mut front_matter_includes = Vec::new();
    let mut evidence_excludes = Vec::new();
    let mut front_matter_lines = Vec::<&str>::new();
    let mut body_checks_ran = true;
    let front_matter = parse_spec_draft_front_matter(text);
    let front_matter_present = front_matter.is_some();
    let body = if let Some(front_matter) = front_matter {
        violations = front_matter.violations;
        fields = front_matter.fields;
        front_matter_questions = front_matter.questions;
        front_matter_lines = front_matter.lines;
        match parse_front_matter_evidence(&front_matter_lines.join("\n"), false) {
            Ok(Some(evidence)) => {
                front_matter_includes = evidence.include;
                evidence_excludes = evidence.exclude;
            }
            Ok(None) => {}
            Err(errors) => violations.extend(errors),
        }
        if front_matter.closed {
            front_matter.body
        } else {
            violations.push("draft front matter is missing its closing ---".to_string());
            violations.push(
                "checks skipped: body intent, section completeness, and fill markers could not run because front matter has no closing ---"
                    .to_string(),
            );
            body_checks_ran = false;
            String::new()
        }
    } else {
        // With no opening delimiter there is no front-matter region to consume. Treat
        // the complete file as Markdown so independent intent and section checks still run.
        text.to_string()
    };

    let mut marker_sections = BTreeSet::new();
    let mut current_section = "front matter".to_string();
    if body_checks_ran {
        for line in body.lines() {
            if let Some(section) = spec_draft_known_heading(line, known_sections) {
                current_section = section;
            }
            if line.contains("<!-- fill:") {
                marker_sections.insert(current_section.clone());
            }
        }
    }
    if !marker_sections.is_empty() {
        violations.push(format!(
            "unfilled_sections: {}",
            marker_sections.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }

    let section = |name: &str| -> String {
        let heading = format!("## {name}");
        body.lines()
            .skip_while(|line| line.trim().to_ascii_lowercase() != heading)
            .skip(1)
            .take_while(|line| !is_section_boundary_heading(line, known_sections))
            // Question-list indentation distinguishes sub-bullets from new questions.
            .map(|line| {
                if name == "open_questions" {
                    line.trim_end()
                } else {
                    line.trim()
                }
            })
            .filter(|line| !line.is_empty())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let body_intent = section("intent");
    let intent = if body_intent.is_empty() {
        fields.get("intent").cloned().unwrap_or_default()
    } else {
        body_intent
    };
    let section_questions = section("open_questions");
    let mut open_questions = front_matter_questions;
    if !section_questions.is_empty() {
        open_questions.extend(parse_open_question_list(&section_questions));
    }
    let (sections, dropped_lines) = spec_document_sections_from_draft_with_known_sections(
        &body,
        &fields,
        &intent,
        known_sections,
    );

    if body_checks_ran {
        let mut section_names = sections.keys().map(String::as_str).collect::<Vec<_>>();
        if !require_sections {
            section_names.extend(SPEC_DRAFT_REQUIRED_SECTIONS.iter().copied());
        }
        violations.extend(spec_draft_shape_violations(
            front_matter_present,
            &intent,
            section_names,
            fields.get("rounds_cap").map(String::as_str),
        ));
        if !dropped_lines.is_empty() {
            violations.push(format!(
                "draft content under an unnameable ## heading was dropped by the splitter ({} line(s), first: {:?}); rename the heading so its section can carry the text",
                dropped_lines.len(),
                dropped_lines[0]
            ));
        }
        if let Err(error) =
            reconcile_sectioned_content_with_known_sections(&body, &sections, known_sections)
        {
            violations.push(error);
        }
    } else {
        // Front matter was present, so validate its scalar fields even though the
        // missing closing delimiter prevents the body checks from running.
        violations.extend(spec_draft_shape_violations(
            true,
            fields
                .get("intent")
                .map(String::as_str)
                .unwrap_or("checked"),
            SPEC_DRAFT_REQUIRED_SECTIONS,
            fields.get("rounds_cap").map(String::as_str),
        ));
    }

    let rounds_cap = fields
        .get("rounds_cap")
        .and_then(|raw| raw.trim().parse::<i64>().ok())
        .filter(|rounds| (SPEC_DRAFT_ROUNDS_CAP_MIN..=SPEC_DRAFT_ROUNDS_CAP_MAX).contains(rounds));
    let append_only_files = match fields.get("append_only_files") {
        None => Vec::new(),
        Some(raw) => match parse_append_only_files_front_matter(raw) {
            Ok(paths) => paths,
            Err(error) => {
                violations.push(error);
                Vec::new()
            }
        },
    };
    let read_only = match fields.get("read_only") {
        None => Vec::new(),
        Some(raw) => match parse_read_only_front_matter(raw) {
            Ok(paths) => paths,
            Err(error) => {
                violations.push(error);
                Vec::new()
            }
        },
    };
    for file in &append_only_files {
        for path in &read_only {
            if fence_overlaps_read_only_path(file, path) {
                violations.push(format!(
                    "append_only_files names {file:?}, which is inside read_only {path:?}; a file the slices append to can't also be read-only. Remove it from one of the two lists."
                ));
            }
        }
    }
    let fence_units = fields.get("fence_units").and_then(|raw| {
        parse_spec_fence_units(raw)
            .map_err(|error| violations.push(error))
            .ok()
    });
    let integration_ref = fields
        .get("integration_ref")
        .map(|value| value.trim().to_string());
    if integration_ref.as_deref().is_some_and(str::is_empty) {
        violations.push("front matter integration_ref must not be empty".to_string());
    }
    let root = fields.get("root").map(|value| value.trim().to_string());
    if let Some(root) = root.as_deref() {
        if root.is_empty() {
            violations.push("front matter root must not be empty".to_string());
        } else if !Path::new(root).is_absolute() {
            violations.push(format!(
                "front matter root must be an absolute path to a registered root of this project, got {root:?}"
            ));
        }
    }
    let validation_only = match fields.get("validation_only") {
        None => false,
        Some(value) => match parse_validation_only(value) {
            Ok(value) => value,
            Err(error) => {
                violations.push(error);
                false
            }
        },
    };
    let mint = match fields.get("mint") {
        None => SpecMintPolicy::Auto,
        Some(value) => match parse_spec_mint_policy(value) {
            Ok(policy) => policy,
            Err(error) => {
                violations.push(error);
                SpecMintPolicy::Auto
            }
        },
    };
    let deferral = match fields.get("deferred_own_artifact") {
        None => None,
        Some(artifact) if artifact.trim().is_empty() => None,
        Some(artifact) => match fields.get("acceptance_depends_on_deferred") {
            None => {
                violations.push(
                    "front matter declares deferred_own_artifact but omits acceptance_depends_on_deferred; the second field carries the signal"
                        .to_string(),
                );
                None
            }
            Some(value) => match parse_validation_only(value) {
                Ok(depends) => Some(SpecDraftDeferral {
                    artifact: artifact.trim().to_string(),
                    acceptance_depends_on_it: depends,
                }),
                Err(error) => {
                    violations.push(error);
                    None
                }
            },
        },
    };

    let slice_demand =
        parse_spec_slice_demand(&front_matter_lines.join("\n")).unwrap_or_else(|error| {
            violations.push(error);
            Default::default()
        });
    if !violations.is_empty() {
        return Err(format_spec_draft_shape_refusal(&violations));
    }
    Ok(ValidatedSpecDraft {
        path: path.to_string_lossy().into_owned(),
        digest,
        bytes,
        sections,
        open_questions,
        rounds_cap,
        integration_ref,
        root,
        includes: front_matter_includes,
        evidence_excludes,
        append_only_files,
        read_only,
        fence_units,
        validation_only,
        mint,
        slice_demand,
        deferral,
    })
}

pub fn spec_draft_slice_demand(
    snapshot: Option<&prefrontal_core::consult::SpecDraftSnapshot>,
) -> Result<prefrontal_core::work_graph::types::SliceWorkerDemand, ManagerOpError> {
    let Some(snapshot) = snapshot else {
        return Ok(Default::default());
    };
    let text = std::str::from_utf8(&snapshot.draft_bytes)
        .map_err(|error| ManagerOpError::draft_invalid(error.to_string()))?;
    let front = split_front_matter(text).map_or("", |(front, _)| front);
    parse_spec_slice_demand(front).map_err(ManagerOpError::draft_invalid)
}

pub fn parse_spec_slice_demand(
    front: &str,
) -> Result<prefrontal_core::work_graph::types::SliceWorkerDemand, String> {
    use prefrontal_core::work_graph::types::{
        valid_model_pin, SliceWorkerDemand, INVALID_MODEL_PIN_MESSAGE,
    };
    let mut demand = SliceWorkerDemand::default();
    let mut seen = HashSet::new();
    for line in front.lines().filter(|line| !line.starts_with([' ', '\t'])) {
        let key = line.split_once(':').map_or(line, |(key, _)| key).trim();
        if !matches!(key, "model" | "iq" | "eq") {
            continue;
        }
        let (_, raw) = line
            .split_once(':')
            .ok_or_else(|| format!("front matter {key} needs the form `key: value`"))?;
        if !seen.insert(key) {
            return Err(format!("front matter sets {key} more than once; keep one"));
        }
        let raw = raw.trim();
        if key == "model" {
            let model = if raw.starts_with('"') {
                serde_json::from_str::<String>(raw)
                    .map_err(|_| INVALID_MODEL_PIN_MESSAGE.to_string())?
            } else if let Some(rest) = raw.strip_prefix('\'') {
                rest.strip_suffix('\'')
                    .ok_or(INVALID_MODEL_PIN_MESSAGE)?
                    .replace("''", "'")
            } else {
                raw.to_string()
            };
            if !valid_model_pin(&model) {
                return Err(INVALID_MODEL_PIN_MESSAGE.to_string());
            }
            demand.model = Some(model);
        } else {
            let score = raw
                .parse::<i64>()
                .ok()
                .filter(|value| (0..=100).contains(value))
                .ok_or_else(|| format!("front matter {key} must be an integer 0-100"))?;
            if key == "iq" {
                demand.iq = Some(score)
            } else {
                demand.eq = Some(score)
            }
        }
    }
    Ok(demand)
}

pub fn spec_recommended_sections_note(missing: &[String]) -> String {
    format!(
        "Draft validation note (non-blocking): recommended sections omitted: {}.",
        missing.join(", ")
    )
}

pub fn parse_append_only_files_front_matter(value: &str) -> Result<Vec<String>, String> {
    let value = value.trim();
    let Some(items) = value
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
    else {
        return Err(format!(
            "front matter append_only_files must be a bracketed list, got {value:?}"
        ));
    };
    if items.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut paths = Vec::new();
    for item in items.split(',') {
        let path = item.trim().trim_matches(['"', '\'']).trim();
        if path.is_empty() {
            return Err("front matter append_only_files contains an empty path".to_string());
        }
        paths.push(path.to_string());
    }
    prefrontal_core::campaign::spec::validated_append_only_files(&paths)
        .map_err(|error| format!("front matter {error}"))
}

/// Parse a front-matter `read_only: [path, dir/]` flow list and check each
/// path's shape. The draft and a refire rulings file share this parser, so
/// both accept and refuse exactly the same lists.
pub fn parse_read_only_front_matter(value: &str) -> Result<Vec<String>, String> {
    let value = value.trim();
    let Some(items) = value
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
    else {
        return Err(format!(
            "front matter read_only must be a bracketed list, got {value:?}"
        ));
    };
    if items.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut paths = Vec::new();
    for item in items.split(',') {
        let path = item.trim().trim_matches(['"', '\'']).trim();
        if path.is_empty() {
            return Err("front matter read_only contains an empty path".to_string());
        }
        paths.push(path.to_string());
    }
    prefrontal_core::campaign::spec::validated_read_only_paths(&paths)
        .map_err(|error| format!("front matter {error}"))
}

/// Extract the full round-zero document from Markdown instead of asking the first
/// aggregator to recreate draft sections that no panel member changed. Advisory
/// omissions travel with this campaign record as notes, not blocking findings.
pub fn spec_document_from_draft(draft: &ValidatedSpecDraft) -> SpecDocument {
    let mut document = SpecDocument::new();
    document.sections = draft.sections.clone();
    document.mint = draft.mint;
    document.append_only_files = draft.append_only_files.clone();
    document.read_only = draft.read_only.clone();
    document.fence_units = draft.fence_units;
    let (_, missing_recommended) = missing_spec_draft_sections(document.sections.keys());
    if !missing_recommended.is_empty() {
        document
            .validation_notes
            .push(spec_recommended_sections_note(&missing_recommended));
    }
    document
}

/// Return the headings that open top-level draft sections. Stored source keys are
/// included by refire callers so custom sections survive an edited-draft overlay.
pub fn spec_draft_known_section_names<'a>(
    stored_sections: impl IntoIterator<Item = &'a str>,
) -> BTreeSet<String> {
    SPEC_DRAFT_REQUIRED_SECTIONS
        .iter()
        .copied()
        .chain(SPEC_DRAFT_RECOMMENDED_SECTIONS.iter().copied())
        .chain([
            "acceptance_criteria",
            "implementation",
            "slice_plan",
            SPEC_REFIRE_RULINGS_SECTION,
        ])
        .chain(stored_sections)
        .map(spec_section_key)
        .collect()
}

/// Extract a known `##` section name. Other level-two headings are body structure,
/// not top-level sections; in particular, slice labels such as `## S1: ...` must
/// not truncate acceptance or constraints text.
pub fn spec_draft_known_heading(line: &str, known_sections: &BTreeSet<String>) -> Option<String> {
    if markdown_heading_level(line) != 2 {
        return None;
    }
    let name = spec_section_key(line.trim_start().strip_prefix("##")?);
    known_sections.contains(&name).then_some(name)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpecDraftSectionBoundary {
    Close,
    Open,
    Unnamed,
}

fn spec_draft_section_boundary(
    line: &str,
    known_sections: &BTreeSet<String>,
) -> Option<(SpecDraftSectionBoundary, Option<String>)> {
    match markdown_heading_level(line) {
        1 => Some((SpecDraftSectionBoundary::Close, None)),
        2 => {
            let name = spec_section_key(line.trim_start().strip_prefix("##")?);
            if name.trim_matches('_').is_empty() {
                Some((SpecDraftSectionBoundary::Unnamed, None))
            } else {
                spec_draft_known_heading(line, known_sections)
                    .map(|name| (SpecDraftSectionBoundary::Open, Some(name)))
            }
        }
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SpecDraftSectionSpan {
    pub(super) name: Option<String>,
    pub(super) start: usize,
    pub(super) end: usize,
}

/// Split once into byte ranges so shape validation can normalize lines while an
/// edited refire can preserve the original body bytes, including line endings.
pub(super) fn split_spec_draft_section_spans(
    body: &str,
    known_sections: &BTreeSet<String>,
) -> Vec<SpecDraftSectionSpan> {
    let mut spans = Vec::new();
    let mut current = None::<(Option<String>, usize)>;
    let mut offset = 0;
    let mut fence = None;
    for line in body.split_inclusive('\n') {
        let without_ending = line.trim_end_matches(['\r', '\n']);
        let fenced = spec_draft_fenced_line(without_ending, &mut fence);
        let boundary = (!fenced)
            .then(|| spec_draft_section_boundary(without_ending, known_sections))
            .flatten();
        if let Some((boundary, name)) = boundary {
            if let Some((name, start)) = current.take() {
                spans.push(SpecDraftSectionSpan {
                    name,
                    start,
                    end: offset,
                });
            }
            current = match boundary {
                SpecDraftSectionBoundary::Close => None,
                SpecDraftSectionBoundary::Open | SpecDraftSectionBoundary::Unnamed => {
                    Some((name, offset + line.len()))
                }
            };
        }
        offset += line.len();
    }
    if let Some((name, start)) = current {
        spans.push(SpecDraftSectionSpan {
            name,
            start,
            end: body.len(),
        });
    }
    spans
}

pub fn spec_document_sections_from_draft(
    body: &str,
    front_matter: &BTreeMap<String, String>,
    validated_intent: &str,
) -> (BTreeMap<String, String>, Vec<String>) {
    spec_document_sections_from_draft_with_known_sections(
        body,
        front_matter,
        validated_intent,
        &spec_draft_known_section_names(std::iter::empty()),
    )
}

pub fn spec_document_sections_from_draft_with_known_sections(
    body: &str,
    front_matter: &BTreeMap<String, String>,
    validated_intent: &str,
    known_sections: &BTreeSet<String>,
) -> (BTreeMap<String, String>, Vec<String>) {
    let mut sections = BTreeMap::<String, String>::new();
    let mut dropped = Vec::<String>::new();
    for SpecDraftSectionSpan { name, start, end } in
        split_spec_draft_section_spans(body, known_sections)
    {
        let text = body[start..end].lines().collect::<Vec<_>>().join("\n");
        let Some(name) = name else {
            dropped.extend(
                text.lines()
                    .filter(|line| !line.trim().is_empty())
                    .map(str::to_string),
            );
            continue;
        };
        if text.trim().is_empty() {
            continue;
        }
        // Repeated known headings MERGE rather than overwrite. Distinct headings can
        // normalize to one name ("## chair rulings (refire)" and the fold's
        // re-emitted "## chair_rulings__refire_" collide by construction on a
        // refire-of-refire), and last-wins silently discarded the earlier
        // region - the reconciliation backstop then refused the whole draft
        // for a loss the author could not see.
        match sections.entry(name) {
            std::collections::btree_map::Entry::Occupied(mut existing) => {
                let merged = existing.get_mut();
                merged.push_str("\n\n");
                merged.push_str(&text);
            }
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(text);
            }
        }
    }
    if !sections.contains_key("intent") {
        let intent = front_matter
            .get("intent")
            .map(String::as_str)
            .unwrap_or(validated_intent);
        if !intent.trim().is_empty() {
            sections.insert("intent".to_string(), intent.to_string());
        }
    }
    (sections, dropped)
}

/// Independent backstop for the section split: count the non-empty lines the draft's
/// known `##` regions contain and require the section map to carry at least that many.
/// This walk deliberately re-derives boundaries from the known-name set rather than
/// calling the splitter's predicate. Unknown `##` lines count as content only while a
/// section is open, matching their role as body text without trusting the split itself.
pub fn reconcile_sectioned_content(
    body: &str,
    sections: &BTreeMap<String, String>,
) -> Result<(), String> {
    reconcile_sectioned_content_with_known_sections(
        body,
        sections,
        &spec_draft_known_section_names(std::iter::empty()),
    )
}

pub fn reconcile_sectioned_content_with_known_sections(
    body: &str,
    sections: &BTreeMap<String, String>,
    known_sections: &BTreeSet<String>,
) -> Result<(), String> {
    let mut expected = 0usize;
    let mut in_sections = false;
    let mut fence = None;
    for line in body.lines() {
        if spec_draft_fenced_line(line, &mut fence) {
            if in_sections && !line.trim().is_empty() {
                expected += 1;
            }
            continue;
        }
        let trimmed = line.trim_start();
        let hashes = trimmed.bytes().take_while(|byte| *byte == b'#').count();
        let heading = hashes > 0
            && trimmed[hashes..]
                .chars()
                .next()
                .is_some_and(char::is_whitespace);
        match (heading, hashes) {
            (true, 2) => {
                let name = spec_section_key(&trimmed[hashes..]);
                if known_sections.contains(&name) || name.trim_matches('_').is_empty() {
                    in_sections = true;
                } else if in_sections {
                    // Unlike a real section heading, an unknown heading is itself
                    // carried as a non-empty content line by the splitter.
                    expected += 1;
                }
                continue;
            }
            (true, 1) => {
                in_sections = false;
                continue;
            }
            _ => {}
        }
        if in_sections && !line.trim().is_empty() {
            expected += 1;
        }
    }
    // The map can legitimately carry MORE lines (the front-matter intent fallback
    // synthesizes a section the body lacks); only a shortfall is content loss.
    let carried: usize = sections
        .values()
        .map(|text| text.lines().filter(|line| !line.trim().is_empty()).count())
        .sum();
    if carried < expected {
        return Err(format!(
            "section split lost draft content: the draft's ## regions hold {expected} non-empty line(s) but the split sections carry only {carried}; the splitter ended a section early"
        ));
    }
    Ok(())
}

/// Fence delimiters and their contents are section text, never section headings.
/// A closing fence must use the opening character, be at least as long, and
/// contain only trailing whitespace; shorter or mixed fences remain code.
pub fn spec_draft_fenced_line(line: &str, fence: &mut Option<(u8, usize)>) -> bool {
    let trimmed = line.trim_start_matches(' ');
    if line.len() - trimmed.len() > 3 {
        return fence.is_some();
    }
    let Some(marker @ (b'`' | b'~')) = trimmed.bytes().next() else {
        return fence.is_some();
    };
    let length = trimmed.bytes().take_while(|byte| *byte == marker).count();
    let suffix = &trimmed[length..];
    if let Some((opening_marker, opening_length)) = *fence {
        if marker == opening_marker && length >= opening_length && suffix.trim().is_empty() {
            *fence = None;
        }
        return true;
    }
    if length >= 3 && (marker != b'`' || !suffix.contains('`')) {
        *fence = Some((marker, length));
        return true;
    }
    false
}

pub fn markdown_heading_level(line: &str) -> usize {
    let trimmed = line.trim_start();
    let hashes = trimmed.bytes().take_while(|byte| *byte == b'#').count();
    if hashes > 0
        && trimmed[hashes..]
            .chars()
            .next()
            .is_some_and(char::is_whitespace)
    {
        hashes
    } else {
        0
    }
}

/// Fold bodies may contain authored `#` or `##` headings. Render both as `###`
/// outside fenced code so they remain visible without impersonating draft sections.
/// Byte ranges and line endings otherwise stay exactly as the aggregator emitted them.
pub fn demote_spec_fold_body_headings(text: &str) -> String {
    let mut rendered = String::with_capacity(text.len());
    let mut fence = None;
    for line in text.split_inclusive('\n') {
        let content = line.trim_end_matches(['\r', '\n']);
        let level = markdown_heading_level(content);
        let prefix = if spec_draft_fenced_line(content, &mut fence) {
            ""
        } else {
            match level {
                1 => "##",
                2 => "#",
                _ => "",
            }
        };
        if prefix.is_empty() {
            rendered.push_str(line);
            continue;
        }
        let indent = content.len() - content.trim_start().len();
        rendered.push_str(&line[..indent]);
        rendered.push_str(prefix);
        rendered.push_str(&line[indent..]);
    }
    rendered
}

/// Known `##` headings open sections and `#` closes the sectioned region. Unknown
/// level-two headings remain inside the current section instead of truncating it.
pub fn is_section_boundary_heading(line: &str, known_sections: &BTreeSet<String>) -> bool {
    spec_draft_section_boundary(line, known_sections).is_some()
}

pub fn is_horizontal_rule(line: &str) -> bool {
    line.len() >= 2 && line.bytes().all(|byte| byte == b'-')
}

pub fn strict_request_resolution(request: &EvidenceRequest) -> Result<RequestResolution, String> {
    if let Some(address) = &request.address {
        use prefrontal_core::consult::EvidenceAddress;
        return match (request.request_type, address) {
            (EvidenceRequestType::Read | EvidenceRequestType::ExpandAround, EvidenceAddress::Read { path, start_line, end_line })
                if !path.is_empty() && *start_line > 0 && end_line >= start_line =>
                Ok(RequestResolution::Interval { path: path.clone(), start_line: *start_line, end_line: *end_line }),
            (EvidenceRequestType::FollowSymbol | EvidenceRequestType::Zoom | EvidenceRequestType::Outline, EvidenceAddress::Symbol { path, symbol }) =>
                Ok(RequestResolution::Symbol { symbol: symbol.clone(), candidate_paths: vec![path.clone()] }),
            (EvidenceRequestType::Outline, EvidenceAddress::Directory { path }) =>
                Ok(RequestResolution::Symbol { symbol: String::new(), candidate_paths: vec![path.clone()] }),
            (EvidenceRequestType::Search, EvidenceAddress::Search { lane, query, path_filter, offset }) if !query.trim().is_empty() =>
                Ok(RequestResolution::Search { lane: lane.clone(), query: query.clone(), path_filter: path_filter.clone(), offset: *offset }),
            (EvidenceRequestType::Git, EvidenceAddress::Git { fact, git_ref, path, hunks }) =>
                Ok(RequestResolution::Git { fact: fact.clone(), git_ref: git_ref.clone(), path: path.clone(), hunks: hunks.clone() }),
            (EvidenceRequestType::Callgraph, EvidenceAddress::Symbol { path, symbol }) =>
                Ok(RequestResolution::Callgraph { op: "callers".into(), symbol: format!("{path}#{symbol}"), depth: 1 }),
            _ => Err("invalid_address: address does not match request type; use a typed path/symbol, line interval, or lane/query/path_filter address".into()),
        };
    }
    if request.target.trim().is_empty() {
        return Err("request target must not be empty".to_string());
    }
    if matches!(
        request.request_type,
        EvidenceRequestType::Read | EvidenceRequestType::ExpandAround
    ) {
        let (path, range) = request
            .target
            .rsplit_once(':')
            .ok_or_else(|| "read target must be path:start-end".to_string())?;
        let (start, end) = range
            .split_once('-')
            .ok_or_else(|| "read target range must be start-end".to_string())?;
        let start = start
            .parse::<u32>()
            .map_err(|_| "read target start line must be a positive integer".to_string())?;
        let end = end
            .parse::<u32>()
            .map_err(|_| "read target end line must be a positive integer".to_string())?;
        if path.trim().is_empty() || start == 0 || end < start {
            return Err(
                "read target must contain a path and an ordered positive range".to_string(),
            );
        }
        return Ok(RequestResolution::Interval {
            path: path.to_string(),
            start_line: start,
            end_line: end,
        });
    }
    Ok(request_resolution(request))
}

pub fn request_resolution(request: &EvidenceRequest) -> RequestResolution {
    fn prompt_symbol_target(target: &str) -> Option<(&str, &str)> {
        let (path, symbol) = target.split_once(':')?;
        let looks_like_path =
            path.contains('/') || path.contains('\\') || Path::new(path).extension().is_some();
        (looks_like_path && !symbol.is_empty())
            .then_some((path, symbol.rsplit(':').next().unwrap_or(symbol)))
    }

    fn valid_looking_git_revision(value: &str) -> bool {
        let value = value.trim();
        let branch_prefix = value
            .split_once('/')
            .map(|(prefix, _)| prefix)
            .is_some_and(|prefix| {
                matches!(
                    prefix,
                    "refs"
                        | "origin"
                        | "upstream"
                        | "remotes"
                        | "heads"
                        | "tags"
                        | "feature"
                        | "release"
                        | "hotfix"
                        | "bugfix"
                )
            });
        value == "HEAD"
            || value.starts_with("HEAD~")
            || value.starts_with("HEAD^")
            || value.starts_with("HEAD@{")
            || value.contains("@{")
            || value.contains('~')
            || value.contains('^')
            || (value.len() >= 7
                && value.len() <= 64
                && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
            || branch_prefix
            || (!value.contains(['/', '\\']) && Path::new(value).extension().is_none())
            || (value.starts_with('v')
                && value
                    .bytes()
                    .skip(1)
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-')))
    }

    fn git_ref_slot_is_path(value: &str) -> bool {
        (value.contains(['/', '\\']) || Path::new(value).extension().is_some())
            && !valid_looking_git_revision(value)
    }

    match request.request_type {
        EvidenceRequestType::Read | EvidenceRequestType::ExpandAround => {
            let (path, interval) = request
                .target
                .rsplit_once(':')
                .map(|(path, range)| (path.to_string(), range))
                .unwrap_or_else(|| (request.target.clone(), "1-200"));
            let (start_line, end_line) = interval
                .split_once('-')
                .and_then(|(start, end)| Some((start.parse().ok()?, end.parse().ok()?)))
                .unwrap_or((1, 200));
            RequestResolution::Interval {
                path,
                start_line,
                end_line,
            }
        }
        EvidenceRequestType::FollowSymbol
        | EvidenceRequestType::Zoom
        | EvidenceRequestType::Outline => {
            let (symbol, target_path) = prompt_symbol_target(&request.target)
                .map(|(path, symbol)| (symbol.to_string(), Some(path.to_string())))
                .unwrap_or_else(|| (request.target.clone(), None));
            let mut candidate_paths = target_path.into_iter().collect::<Vec<_>>();
            if let Some(scope) = request.scope.as_ref().filter(|scope| {
                candidate_paths.is_empty()
                    && !scope.contains(char::is_whitespace)
                    && !scope.contains(':')
            }) {
                if !candidate_paths.contains(scope) {
                    candidate_paths.push(scope.clone());
                }
            }
            RequestResolution::Symbol {
                symbol,
                candidate_paths,
            }
        }
        EvidenceRequestType::Callgraph => {
            let (op, symbol, target_path) =
                if let Some((path, symbol)) = prompt_symbol_target(&request.target) {
                    (
                        "callers".to_string(),
                        symbol.to_string(),
                        Some(path.to_string()),
                    )
                } else {
                    let (op, symbol) = request
                        .target
                        .split_once(':')
                        .map(|(op, symbol)| (op.to_string(), symbol.to_string()))
                        .unwrap_or_else(|| ("callers".to_string(), request.target.clone()));
                    (op, symbol, None)
                };
            let path = target_path.or_else(|| {
                request
                    .scope
                    .as_deref()
                    .filter(|scope| {
                        scope.contains('/') || scope.contains('.') || scope.contains('\\')
                    })
                    .map(str::to_string)
            });
            RequestResolution::Callgraph {
                op,
                symbol: path
                    .map(|path| format!("{path}#{symbol}"))
                    .unwrap_or(symbol),
                depth: 1,
            }
        }
        EvidenceRequestType::Git => {
            let mut parts = request.target.splitn(3, ':');
            let fact = parts.next().unwrap_or("commit").to_string();
            let mut git_ref = parts.next().unwrap_or("HEAD").to_string();
            let mut path = parts.next().map(str::to_string);
            if path.is_none() && git_ref_slot_is_path(&git_ref) {
                path = Some(std::mem::replace(&mut git_ref, "HEAD".to_string()));
            }
            RequestResolution::Git {
                fact,
                git_ref,
                path: path.or_else(|| request.scope.clone()),
                hunks: None,
            }
        }
        EvidenceRequestType::Search => RequestResolution::Search {
            lane: request
                .scope
                .as_deref()
                .map(|scope| {
                    if matches!(scope, "lexical" | "regex" | "semantic") {
                        scope
                    } else {
                        "lexical"
                    }
                })
                .unwrap_or("semantic")
                .to_string(),
            query: request.target.clone(),
            path_filter: request
                .scope
                .clone()
                .filter(|scope| !matches!(scope.as_str(), "lexical" | "regex" | "semantic")),
            offset: 0,
        },
    }
}
