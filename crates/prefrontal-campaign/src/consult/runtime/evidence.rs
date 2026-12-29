//! Consult evidence.

use super::*;
use crate::consult::evidence_images::{has_image_signature, ImageBudget, IMAGE_TOO_LARGE};
use crate::consult::evidence_text::{
    count_lines, starts_binary, EvidenceFile, SelectedLines, WholeFile,
};
use crate::consult::follow_up_progress::{FollowUpOutcome, OutcomeStatus};
use prefrontal_core::consult::{ArbitrationResult, EvidenceRecord, RequestExecutionRecord};

pub(super) fn extend_round_follow_up_outcomes(
    outcomes: &mut Vec<FollowUpOutcome>,
    round: i64,
    requests: &[ResolvedRequest],
    executions: &[RequestExecutionRecord],
    budget: &Value,
    evidence: &[EvidenceRecord],
) -> Result<(), ManagerOpError> {
    for execution in executions {
        if let Some(request) = requests
            .iter()
            .find(|request| request.key == execution.request_key)
        {
            outcomes.push(crate::consult::follow_up_progress::outcome(
                round, request, execution, evidence,
            ));
        }
    }
    if let Some(closed) = budget.get("closed_outcomes") {
        outcomes.extend(
            serde_json::from_value::<Vec<FollowUpOutcome>>(closed.clone())
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
        );
    }
    if let Some(arbitration) = budget
        .get("arbitration")
        .and_then(|value| serde_json::from_value::<ArbitrationResult>(value.clone()).ok())
    {
        for (request,status,reason) in arbitration.carries.into_iter().map(|carry|(carry.request,OutcomeStatus::Admitted,"carried: not executed; evidence need remains open"))
            .chain(arbitration.dropped_after_two_carries.into_iter().map(|request|(request,OutcomeStatus::Closed,"evidence_supply_gap: request dropped after two carries without execution"))) {
            outcomes.push(FollowUpOutcome {round,request,status,permanent:false,reason:Some(reason.into()),reason_code:Some("round_capacity".into()),alternatives:vec![],continuations:vec![],unit_ids:vec![],body_continuation_fulfilled:false});
        }
    }
    Ok(())
}

impl CampaignService {
    /// Place the prompt-mentioned files the fire deferred, now that `ceiling` (the
    /// seated panel's, or the one the gather must fit) is known. Each deferred file
    /// gets its share of what the package ceiling leaves after the included files
    /// and the mentioned files the fire already sent whole. A file that fits goes
    /// whole; one that does not goes as the full source of the symbols the prompt
    /// names next to it. Otherwise, search-selected source seeds the package and a
    /// pointer tells the gatherer what remains to read. Every placement is recorded as an
    /// evidence unit whose source tool is `prompt.named_path`, which also marks the
    /// placement done: a later call is a no-op. Nothing here fails the consult
    /// except a store error.
    pub async fn place_deferred_named_paths(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        ceiling: Option<&prefrontal_core::consult::PackageCeiling>,
    ) -> Result<(), ManagerOpError> {
        use crate::consult::named_paths::{
            named_path_budget, share_named_path_budget, NamedPathMode, NAMED_PATH_SOURCE_TOOL,
        };
        let consult = &snapshot.consult;
        let named = consult_named_paths(consult)?;
        let deferred = named
            .iter()
            .filter(|path| path.mode == NamedPathMode::Deferred)
            .collect::<Vec<_>>();
        if deferred.is_empty() {
            return Ok(());
        }
        let units = ports
            .store()
            .list_consult_evidence(&consult.consult_id, None)
            .map_err(ManagerOpError::store)?
            .iter()
            .filter_map(|record| evidence_record_to_unit(record).ok())
            .collect::<Vec<_>>();
        let placed = units
            .iter()
            .any(|unit| unit.source.tool == NAMED_PATH_SOURCE_TOOL);
        if placed {
            return Ok(());
        }
        let ceiling = ceiling
            .cloned()
            .unwrap_or_else(|| crate::consult::budget::seat("unknown panel", None, None));
        let include_files = recorded_named_files(consult)?;
        let include_tokens = named_file_token_estimate(
            &include_files
                .iter()
                .map(|(path, bytes)| (path.as_str(), *bytes))
                .collect::<Vec<_>>(),
        );
        let fire_whole_tokens = named
            .iter()
            .filter(|path| path.mode == NamedPathMode::Whole)
            .map(|path| path.tokens())
            .sum::<u64>();
        let budget = named_path_budget(
            ceiling.tokens,
            include_tokens.saturating_add(comparison_unit_tokens(&units)),
        )
        .saturating_sub(fire_whole_tokens);
        let shares = share_named_path_budget(
            &deferred
                .iter()
                .map(|path| path.tokens())
                .collect::<Vec<_>>(),
            budget,
        );
        let head = consult.evidence_head_sha.clone().unwrap_or_default();
        let mut root: Option<Result<PathBuf, String>> = None;
        let mut drafts = Vec::new();
        for (named, (share, fits)) in deferred.into_iter().zip(shares) {
            let mut notes = Vec::<String>::new();
            let mut sent_symbols = Vec::<String>::new();
            let mut mode = if fits {
                NamedPathMode::Whole
            } else if named.symbols.is_empty() {
                NamedPathMode::Pointer
            } else {
                NamedPathMode::Symbols
            };
            if mode == NamedPathMode::Whole {
                match pinned_named_path_text(consult, &head, named) {
                    Ok(text) => drafts.push(named_path_evidence_draft(
                        EvidencePayload::Include(
                            prefrontal_core::evidence::types::IncludeEvidence {
                                path: named.path.clone(),
                                sha256: named.sha256.clone(),
                                bytes: named.bytes,
                                text,
                                truncated: false,
                                placed_bytes: Some(named.bytes),
                            },
                        ),
                        named_path_source_args(named, share, mode, &[], &[]),
                        &head,
                    )?),
                    Err(error) => {
                        notes.push(error);
                        mode = NamedPathMode::Pointer;
                    }
                }
            }
            if mode == NamedPathMode::Symbols {
                if root.is_none() {
                    root = Some(
                        self.evidence_read_root(ports, consult)
                            .await
                            .map_err(|error| error.message),
                    );
                }
                match root.as_ref().expect("evidence root was just resolved") {
                    Ok(root) => {
                        let mut spent = 0u64;
                        for symbol in named.symbols.iter().take(NAMED_PATH_SYMBOL_LIMIT) {
                            match self
                                .zoom_named_symbol(ports, consult, root, &named.path, symbol)
                                .await
                            {
                                Ok(symbol_drafts) => {
                                    let tokens = symbol_drafts
                                        .iter()
                                        .map(evidence_draft_text_tokens)
                                        .sum::<u64>();
                                    if spent.saturating_add(tokens) > share {
                                        notes.push(format!(
                                            "`{symbol}` (~{tokens} tokens) did not fit the file's share"
                                        ));
                                        continue;
                                    }
                                    spent = spent.saturating_add(tokens);
                                    drafts.extend(symbol_drafts);
                                    sent_symbols.push(symbol.clone());
                                }
                                Err(error) => {
                                    notes.push(format!("`{symbol}` could not be read: {error}"))
                                }
                            }
                        }
                    }
                    Err(error) => {
                        notes.push(format!("the evidence checkout is unavailable: {error}"))
                    }
                }
                if sent_symbols.is_empty() {
                    mode = NamedPathMode::Pointer;
                }
            }
            let mut search_supplied = false;
            if mode == NamedPathMode::Pointer && share > 0 {
                if root.is_none() {
                    root = Some(
                        self.evidence_read_root(ports, consult)
                            .await
                            .map_err(|error| error.message),
                    );
                }
                match root.as_ref().expect("evidence root was just resolved") {
                    Ok(root) => match self.search_named_path_at_head(
                        consult,
                        root,
                        &named.path,
                        share as usize,
                    ) {
                        Ok(excerpts) => {
                            search_supplied = excerpts.iter().any(|draft| draft.kind == "snippet");
                            drafts.extend(excerpts);
                        }
                        Err(error) => notes.push(error),
                    },
                    Err(error) => notes.push(error.clone()),
                }
            }
            if mode != NamedPathMode::Whole {
                let sent = if search_supplied {
                    "excerpts that a search for the request's terms selected from it were sent instead".to_string()
                } else if sent_symbols.is_empty() {
                    "nothing of it was sent; the gatherer was pointed at it to read the parts the request needs".to_string()
                } else {
                    format!(
                        "only the full source of {} was sent; the gatherer was pointed at the rest",
                        sent_symbols
                            .iter()
                            .map(|symbol| format!("`{symbol}`"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                };
                let noted = if notes.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", notes.join("; "))
                };
                drafts.push(named_path_evidence_draft(
                    EvidencePayload::Omission(prefrontal_core::evidence::types::OmissionEvidence {
                        what: named.path.clone(),
                        why: prefrontal_core::evidence::types::OmissionWhy::Budget,
                        detail: format!(
                            "the request names {} ({} bytes, ~{} tokens), which is larger than its share of {share} tokens of the panel's package ceiling ({}), so it was not sent whole: {sent}{noted}. Request any other part of it you need.",
                            named.path,
                            named.bytes,
                            named.tokens(),
                            ceiling.describe(),
                        ),
                    }),
                    named_path_source_args(named, share, mode, &sent_symbols, &notes),
                    &head,
                )?);
            }
        }
        ports
            .store()
            .seed_named_path_evidence(&consult.consult_id, &drafts, now_ms())
            .map_err(ManagerOpError::store)?;
        Ok(())
    }

    /// Search the pinned source before choosing a bounded excerpt. The git-object
    /// reader uses the same immutable bytes as the rest of the evidence package;
    /// neither a large file nor a later working-tree edit can change its result.
    pub fn search_named_path_at_head(
        &self,
        consult: &ConsultRecord,
        root: &Path,
        path: &str,
        budget: usize,
    ) -> Result<Vec<prefrontal_core::consult::EvidenceDraft>, String> {
        let head = consult
            .evidence_head_sha
            .as_deref()
            .ok_or("named_path_search_head_unavailable")?;
        let path_words: BTreeSet<_> = path
            .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
            .map(str::to_ascii_lowercase)
            .collect();
        let prompt = consult_request_prose(&consult.prompt_json);
        let terms: BTreeSet<_> = prompt
            .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
            .filter(|word| (4..=64).contains(&word.len()))
            .filter(|word| !path_words.contains(&word.to_ascii_lowercase()))
            .filter(|word| {
                ![
                    "review", "context", "read", "file", "files", "source", "design", "against",
                    "from", "with", "this", "that", "only", "whole", "code", "check",
                ]
                .contains(&word.to_ascii_lowercase().as_str())
            })
            .take(32)
            .map(regex::escape)
            .collect();
        let structural = "^(pub(\\([^)]*\\))? )?(async )?(fn|struct|enum|impl|trait) ";
        let query = terms.into_iter().collect::<Vec<_>>().join("|");
        for query in [query.as_str(), structural] {
            if query.is_empty() {
                continue;
            }
            let kind = ResolvedRequestKind::Search {
                lane: "regex".into(),
                query: query.into(),
                path_filter: Some(path.into()),
                offset: 0,
            };
            let mut drafts = crate::consult::pinned_follow_up::execute(
                root,
                head,
                &kind,
                (budget / 3).min(2048),
                &prompt,
            )?;
            let trace: Value =
                serde_json::from_str(&drafts[0].unit_json).map_err(|error| error.to_string())?;
            let Some(body) = trace
                .pointer("/source/args/bodyContinuation")
                .filter(|body| !body.is_null())
            else {
                continue;
            };
            let request: EvidenceRequest =
                serde_json::from_value(body.clone()).map_err(|error| error.to_string())?;
            let resolution = strict_request_resolution(&request)?;
            let mut lowered = lower_requests(
                &[LowerRequestInput {
                    member_id: "named-path".into(),
                    ordinal: 0,
                    request,
                    resolution,
                }],
                &LoweringContext {
                    repository_root: root.to_string_lossy().into_owned(),
                    resolved_scope: root.to_string_lossy().into_owned(),
                },
            );
            let read = lowered
                .requests
                .pop()
                .ok_or("named_path_search_body_unavailable")?;
            let used = drafts
                .iter()
                .map(|draft| draft.unit_json.len())
                .sum::<usize>()
                .div_ceil(3);
            drafts.extend(crate::consult::pinned_follow_up::execute(
                root,
                head,
                &read.kind,
                budget.saturating_sub(used).min(4096),
                &prompt,
            )?);
            return Ok(drafts);
        }
        Ok(Vec::new())
    }

    /// The full source of one symbol in a mentioned file, as signature evidence,
    /// read with AFT's `zoom` on the consult's pinned evidence checkout: the same
    /// extraction a seat's `zoom` request goes through.
    pub async fn zoom_named_symbol(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        root: &Path,
        path: &str,
        symbol: &str,
    ) -> Result<Vec<prefrontal_core::consult::EvidenceDraft>, String> {
        let arguments = json!({ "filePath": path, "symbols": symbol });
        #[cfg(any(test, feature = "test-support"))]
        if prefrontal_base::test_mode::active() {
            if let Some(reply) =
                crate::consult::named_paths::named_symbol_zoom_for_test(path, symbol)
            {
                return reply.and_then(|reply| {
                    signature_drafts_from_reply(root, symbol, path, "zoom", arguments, &reply)
                });
            }
        }
        let session = format!("alfonso:consult-{}-named", consult.consult_id);
        let scope = self
            .consult_follow_up_scope_ready(ports, &consult.consult_id, root)
            .await
            .map_err(|error| error.to_string())?;
        let reply = call_aft_tool(
            &self.ctx.connection_file,
            root,
            scope,
            &session,
            "zoom",
            arguments.clone(),
        )
        .await
        .map_err(|error| error.to_string())?;
        signature_drafts_from_reply(root, symbol, path, "zoom", arguments, &reply)
    }

    /// Check required evidence against every possible class before classification.
    /// An unavailable panel cannot establish a capacity; the drive checks it again.
    pub async fn enforce_include_intake_ceiling(
        &self,
        params: &AthenaConsultParams,
        snapshot: &mut PreparedEvidenceSnapshot,
        spec: bool,
    ) -> Result<(), ManagerOpError> {
        // Mint-only refires seat no panel. Their evidence goes to the mint generator
        // on the source aggregator's route, not through this panel discussion budget.
        if params.mode == SpecRefireMode::MintOnly {
            return Ok(());
        }
        let includes = &snapshot.includes;
        let total_bytes = includes
            .iter()
            .filter(|include| include.record.is_text())
            .map(|include| include.record.bytes)
            .sum::<u64>();
        let include_sizes = includes
            .iter()
            .filter(|include| include.record.is_text())
            .map(|include| (include.record.path.as_str(), include.record.bytes))
            .collect::<Vec<_>>();
        if total_bytes > ATHENA_EVIDENCE_INCLUDE_LIMIT {
            return Err(evidence_intake_error("evidence_include_too_large", format!(
                "combined refire evidence total {total_bytes} bytes exceeds {ATHENA_EVIDENCE_INCLUDE_LIMIT} bytes; {} includes. {}",
                includes.len(), size_refusal_listing(&include_sizes)
            )));
        }
        let named_files = includes
            .iter()
            .filter(|include| !include.record.prompt_named && include.record.is_text())
            .map(|include| {
                (
                    evidence_include_display(&include.record),
                    include.record.bytes,
                )
            })
            .collect::<Vec<_>>();
        let files = named_files
            .iter()
            .map(|(path, bytes)| (path.as_str(), *bytes))
            .collect::<Vec<_>>();
        if files.is_empty() {
            return Ok(());
        }
        let package_tokens =
            named_file_token_estimate(&files) + comparison_tokens(snapshot.comparison.as_ref());
        let intake_facts = || {
            json!({
                "includes":files.len(),
                // The caller knows its own list; it needs the files worth cutting.
                "largestFiles":largest_files(&files),
                "comparisonTokens":comparison_tokens(snapshot.comparison.as_ref()),
                "includeBytes":total_bytes,"packageTokens":package_tokens,
            })
        };
        let mut routing_refusals = Vec::new();
        for class in fire_candidate_classes(params, spec) {
            prefrontal_base::call_keepalive::blocking::check()
                .map_err(|error| ManagerOpError::executor(error.to_string()))?;
            let normalized = normalized_panel_class(&class);
            let probe_input = RouteSelectPanelInput {
                cost: None,
                consumer: prefrontal_core::module_name!(".athena").to_string(),
                project_root: Some(params.repository_directory().to_owned()),
                package_tokens: Some(package_tokens),
                task_id: "evidence-intake".to_string(),
                substrate: WorkerSubstrate::Broca,
                panel_spec: json!({"class": normalized, "diversity": "family"}),
                seed: None,
                exclude_route_keys: params.exclude_route_keys.clone(),
                required_capabilities: None,
                available_models: params.available_models.clone(),
                subscription_keys: params.subscription_keys.clone(),
                send_id: None,
            };
            let estimate = if let Some(cached) = snapshot.package_ceiling_estimates.get(normalized)
            {
                cached.clone()
            } else {
                let selection = match self.probe_package_ceiling(probe_input.clone()).await {
                    Ok(selection) => selection,
                    Err(error)
                        if super::seating::panel_wait::selection_wait_error(&error.message) =>
                    {
                        log_deferred_intake_capacity(normalized);
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                package_ceiling_estimate(normalized, &selection)?
            };
            let package_unmeetable = estimate
                .shortfall
                .as_ref()
                .is_some_and(|value| value["code"] == "package_unmeetable");
            let ceiling_exceeded = estimate
                .ceiling
                .as_ref()
                .is_some_and(|ceiling| ceiling.tokens < package_tokens);
            if (estimate.seated_members < estimate.panel_width
                || ceiling_exceeded
                || estimate.ceiling.is_none())
                && super::seating::panel_wait::panel_model_wait_error(estimate.shortfall.as_ref())
                    .is_some()
            {
                log_deferred_intake_capacity(normalized);
                continue;
            }
            if spec
                && (estimate.seated_members == 0
                    || ceiling_exceeded
                    || estimate.ceiling.is_none()
                    || (package_unmeetable && estimate.seated_members < 2))
            {
                // An unavailable catalog route need not have been eligible for a seat.
                // Compare an unconstrained estimate before treating it as a blocker.
                let baseline = if package_unmeetable && estimate.seated_members < 2 {
                    Some(
                        self.probe_package_ceiling(RouteSelectPanelInput {
                            package_tokens: None,
                            ..probe_input
                        })
                        .await?,
                    )
                } else {
                    None
                };
                return Err(spec_include_intake_refusal(
                    &estimate,
                    baseline.as_ref(),
                    intake_facts(),
                    package_tokens,
                ));
            }
            snapshot
                .package_ceiling_estimates
                .entry(normalized.to_owned())
                .or_insert_with(|| estimate.clone());
            if package_unmeetable && (!spec || estimate.seated_members < 2) {
                routing_refusals.push(json!({"class":class,"shortfall":estimate.shortfall}));
                continue;
            }
            let seated = estimate.ceiling;
            if !seated
                .as_ref()
                .is_some_and(|ceiling| ceiling.tokens >= package_tokens)
            {
                let capacity = seated
                    .map(|ceiling| ceiling.describe())
                    .unwrap_or_else(|| "no available panel capacity".into());
                routing_refusals.push(
                    json!({"class":class,"packageTokens":package_tokens,"capacity":capacity}),
                );
            }
        }
        if routing_refusals.is_empty() {
            return Ok(());
        }
        let detail = routing_refusals
            .iter()
            .map(|refusal| {
                let class = refusal["class"].as_str().unwrap_or("unknown");
                if let Some(capacity) = refusal["capacity"].as_str() {
                    format!("{class}: required package ~{package_tokens} tokens exceeds {capacity}")
                } else {
                    format!(
                        "{class}: {}",
                        package_shortfall_reason(&refusal["shortfall"])
                    )
                }
            })
            .collect::<Vec<_>>()
            .join("; ");
        let message = format!("required evidence cannot be placed without truncation: {} includes, comparison ~{} tokens; together {total_bytes} bytes, ~{package_tokens} tokens. Consult refused before model spend: {detail}. Use evidence.include line ranges (path:start-end), fewer files, or models with larger context windows. {}", files.len(), comparison_tokens(snapshot.comparison.as_ref()), size_refusal_listing(&files));
        Err(evidence_intake_error(
            "evidence_include_exceeds_budget",
            message,
        ))
    }

    pub async fn fire_package_tokens(&self, _params: &AthenaConsultParams, _spec: bool) -> usize {
        fire_package_ceiling()
    }

    pub async fn prepare_comparison_at_fire(
        &self,
        params: &AthenaConsultParams,
        snapshot: &mut PreparedEvidenceSnapshot,
        spec: bool,
    ) -> Result<(), ManagerOpError> {
        if snapshot.head_sha.is_empty() {
            return Ok(());
        }
        let root = PathBuf::from(
            prefrontal_base::worktree::repository_root(params.repository_directory())
                .map_err(|error| ManagerOpError::invalid(error.to_string()))?,
        );
        if crate::consult::partition_scope::prompt_commit_range(
            &params.prompt,
            &root,
            Some(&snapshot.head_sha),
        )
        .is_none()
        {
            return Ok(());
        }
        let mut paths = snapshot
            .includes
            .iter()
            .filter(|include| include.record.foreign.is_none())
            .map(|include| include.record.path.clone())
            .chain(
                snapshot
                    .named_paths
                    .iter()
                    .filter(|candidate| {
                        !Path::new(&candidate.named.path).is_absolute()
                            && matches!(
                                candidate.named.mode,
                                crate::consult::named_paths::NamedPathMode::Deferred
                                    | crate::consult::named_paths::NamedPathMode::Whole
                                    | crate::consult::named_paths::NamedPathMode::NotInRepository
                            )
                    })
                    .map(|candidate| candidate.named.path.clone()),
            )
            .collect::<Vec<_>>();
        // Explicit directories and deleted files may have no head-side attachment.
        if let Some(evidence) = &params.evidence {
            for path in &evidence.include {
                let (path, _) = evidence_range_path(Path::new(path))?;
                let path = if path.is_absolute() {
                    path
                } else {
                    root.join(path)
                };
                if let Ok(relative) = include_repo_relative(&root, &path) {
                    paths.push(relative.to_string_lossy().into_owned());
                }
            }
        }
        paths.sort();
        paths.dedup();
        let tokens = self
            .fire_package_tokens(params, spec)
            .await
            .saturating_sub(1_024);
        snapshot.comparison = crate::consult::comparison::prepare(
            &root,
            &params.prompt,
            &snapshot.head_sha,
            &paths,
            tokens,
        )
        .map_err(ManagerOpError::invalid)?;
        if snapshot.comparison.is_some() {
            let mut kept = Vec::new();
            for include in std::mem::take(&mut snapshot.includes) {
                // Explicit includes remain required source evidence even when a
                // comparison diff is available. Only prompt mentions are optional.
                if !include.record.prompt_named || include.record.foreign.is_some() {
                    kept.push(include);
                    continue;
                }
                snapshot.named_paths.push(NamedPathCandidate {
                    named: crate::consult::named_paths::NamedPath {
                        path: include.record.path,
                        bytes: include.record.bytes,
                        sha256: include.record.sha256,
                        symbols: Vec::new(),
                        mode: crate::consult::named_paths::NamedPathMode::Deferred,
                        notes: vec![
                            "Whole-file context is optional after the comparison diff reservation."
                                .to_string(),
                        ],
                    },
                    bytes: include.bytes,
                });
            }
            snapshot.includes = kept;
        }
        Ok(())
    }

    /// Freeze whole-file context only after reserving comparison evidence. Files
    /// too large for their share are deferred until the seated ceiling is known.
    pub async fn place_named_paths_at_fire(
        &self,
        params: &AthenaConsultParams,
        snapshot: &mut PreparedEvidenceSnapshot,
        spec: bool,
    ) {
        use crate::consult::named_paths::{
            named_path_budget, share_named_path_budget, NamedPathMode,
        };
        // A mention that is not in the repository has nothing to send and keeps its
        // mode; only the files that exist share the budget.
        let mut candidates = snapshot
            .named_paths
            .iter_mut()
            .filter(|candidate| candidate.named.mode == NamedPathMode::Deferred)
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return;
        }
        let explicit_tokens = comparison_tokens(snapshot.comparison.as_ref()).saturating_add(
            snapshot
                .includes
                .iter()
                .filter(|include| !include.record.prompt_named && include.record.is_text())
                .fold(0usize, |total, include| {
                    total.saturating_add(crate::consult::named_paths::estimated_tokens(
                        include.record.bytes,
                    ) as usize)
                }),
        );
        let fits: Vec<bool> = {
            let budget = named_path_budget(
                self.fire_package_tokens(params, spec).await,
                explicit_tokens,
            );
            let tokens = candidates
                .iter()
                .map(|candidate| candidate.named.tokens())
                .collect::<Vec<_>>();
            share_named_path_budget(&tokens, budget)
                .into_iter()
                .map(|(_, fits)| fits)
                .collect()
        };
        let mut total = snapshot
            .includes
            .iter()
            .filter(|include| include.record.is_text())
            .fold(0u64, |total, include| {
                total.saturating_add(include.record.bytes)
            });
        for (candidate, fits) in candidates.iter_mut().zip(fits) {
            let within_limit =
                total.saturating_add(candidate.named.bytes) <= ATHENA_EVIDENCE_INCLUDE_LIMIT;
            // Contents that were not kept are read again when the file is placed later.
            let held = candidate.bytes.len() as u64 == candidate.named.bytes;
            candidate.named.mode = if fits && within_limit && held {
                NamedPathMode::Whole
            } else {
                NamedPathMode::Deferred
            };
            if candidate.named.mode != NamedPathMode::Whole {
                candidate.bytes = Vec::new();
                continue;
            }
            total = total.saturating_add(candidate.named.bytes);
            snapshot.includes.push(FrozenEvidenceInclude {
                record: EvidenceIncludeRecord {
                    path: candidate.named.path.clone(),
                    sha256: candidate.named.sha256.clone(),
                    bytes: candidate.named.bytes,
                    file_sha256: None,
                    file_bytes: None,
                    placed_bytes: Some(candidate.named.bytes),
                    prompt_named: true,
                    foreign: None,
                    selection: None,
                    image: false,
                    skip_reason: None,
                },
                bytes: std::mem::take(&mut candidate.bytes),
            });
        }
        snapshot
            .includes
            .sort_by(|left, right| left.record.path.cmp(&right.record.path));
    }

    pub fn follow_up_outcomes(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<Vec<crate::consult::follow_up_progress::FollowUpOutcome>, ManagerOpError> {
        self.follow_up_outcomes_with_last_round(ports, snapshot, None)
    }

    pub(super) fn follow_up_outcomes_with_last_round(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        last_round: Option<i64>,
    ) -> Result<Vec<crate::consult::follow_up_progress::FollowUpOutcome>, ManagerOpError> {
        let evidence = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(ManagerOpError::store)?;
        let mut outcomes = Vec::new();
        let last_round = match last_round {
            Some(round) => round,
            None => ports
                .store()
                .list_panel_rounds(&snapshot.consult.consult_id)
                .map_err(ManagerOpError::store)?
                .iter()
                .map(|panel| panel.round)
                .max()
                .unwrap_or(snapshot.consult.round)
                .max(snapshot.consult.round),
        };
        for round in 0..=last_round {
            let Some(merge) = ports
                .store()
                .get_merge_round(&snapshot.consult.consult_id, round)
                .map_err(ManagerOpError::store)?
            else {
                continue;
            };
            let requests: Vec<ResolvedRequest> =
                serde_json::from_str(&merge.resolved_requests_json)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            let executions = ports
                .store()
                .list_request_executions(&snapshot.consult.consult_id, round)
                .map_err(ManagerOpError::store)?;
            extend_round_follow_up_outcomes(
                &mut outcomes,
                round,
                &requests,
                &executions,
                &serde_json::from_str(&merge.budget_json).unwrap_or(Value::Null),
                &evidence,
            )?;
        }
        crate::consult::follow_up_progress::reconcile_body_continuations(&mut outcomes, &evidence);
        Ok(outcomes)
    }

    pub async fn consult_follow_up_scope_ready(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
        root: &Path,
    ) -> Result<subc_client_rs::ScopeSelector, AftDirectError> {
        let row = ports.store().register_consult_follow_up_scope_at(
            consult_id, &root.to_string_lossy(), now_ms(),
        ).map_err(|error| AftDirectError::Unavailable(error.to_string()))?
            .ok_or_else(|| AftDirectError::Unavailable("no evidence-read scope for this consult: it has finished, or its caller's session has no live scope".into()))?;
        let synced = prefrontal_base::scope_owner::wait_scope_held(
            &row.scope_ref,
            row.scope_epoch,
            prefrontal_base::scope_owner::SCOPE_SYNC_WAIT,
        )
        .await;
        let synced = if prefrontal_base::test_mode::active() {
            match synced {
                Err(prefrontal_base::scope_owner::ScopeWaitError::NoOwner) => Ok(()),
                other => other,
            }
        } else {
            synced
        };
        synced.map_err(|error| AftDirectError::Unavailable(error.to_string()))?;
        prefrontal_base::outbound_scope::core_scope_selector(
            &row.scope_ref,
            row.scope_epoch,
            &prefrontal_base::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID)
                .attributes,
            "aft",
        )
        .map_err(|error| AftDirectError::Unavailable(error.message()))
    }

    pub async fn execute_deterministic_request_with_client(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        request: &ResolvedRequest,
        frozen_root: &Path,
        client: &impl crate::consult::follow_up::AftFollowUpClient,
    ) -> Result<Vec<prefrontal_core::consult::EvidenceDraft>, AftDirectError> {
        if snapshot.consult.evidence_ref.is_some() {
            let revision = snapshot
                .consult
                .evidence_head_sha
                .as_deref()
                .ok_or_else(|| {
                    AftDirectError::InvalidReply(
                        "pinned_follow_up_refused: pinned evidence has no resolved commit".into(),
                    )
                })?;
            let budget = self
                .remaining_consult_package_budget(ports, snapshot, frozen_root)
                .map_err(|error| AftDirectError::InvalidReply(error.message))?;
            let per_unit = snippet_token_ceiling(
                budget,
                request
                    .contributions
                    .iter()
                    .filter_map(|item| item.max_tokens)
                    .min(),
            )
            .min(budget);
            let records = ports
                .store()
                .list_consult_evidence(&snapshot.consult.consult_id, None)
                .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
            let mut named = format!(
                "{}\n{}",
                snapshot.consult.prompt_json,
                records
                    .iter()
                    .map(|unit| unit.unit_json.as_str())
                    .collect::<Vec<_>>()
                    .join("\n")
            );
            // Git objects cannot contain ignored or untracked attachments. Supply
            // their durable frozen bytes, never the include's live origin folder.
            let mut includes = std::collections::BTreeMap::new();
            for record in records.iter().filter(|record| record.kind == "include") {
                let unit = evidence_record_to_unit(record).map_err(AftDirectError::InvalidReply)?;
                if let EvidencePayload::Include(include) = unit.payload {
                    if format!("{:x}", Sha256::digest(include.text.as_bytes())) != include.sha256
                        || include.text.len() as u64 != include.bytes
                    {
                        return Err(AftDirectError::InvalidReply(format!("the attached file {} no longer matches the checksum recorded when the consult started, so it can't be served", include.path)));
                    }
                    includes.insert(include.path, include.text);
                }
            }
            let mut remaining_bytes = budget.saturating_mul(3);
            let mut kind = request.kind.clone();
            let mut pages = Vec::new();
            loop {
                let drafts = crate::consult::pinned_follow_up::execute_with_includes(
                    Path::new(&snapshot.consult.repository_root()),
                    revision,
                    &kind,
                    per_unit.min(remaining_bytes / 3),
                    &named,
                    &includes,
                );
                let drafts = match drafts {
                    Ok(drafts) => drafts,
                    Err(_) if !pages.is_empty() => break,
                    Err(error) => return Err(AftDirectError::InvalidReply(error)),
                };
                let next = drafts
                    .last()
                    .and_then(|draft| serde_json::from_str::<Value>(&draft.unit_json).ok())
                    .and_then(|unit| unit.pointer("/source/args/continuation").cloned())
                    .filter(|value| !value.is_null());
                // A named diff can point outside the pin's ancestry. Carry forward
                // the authorized page's resolved range, not its moving ref names.
                if pages.is_empty() {
                    if let Some(range) = next
                        .as_ref()
                        .and_then(|request| request.pointer("/address/git_ref"))
                        .and_then(Value::as_str)
                    {
                        named.push('\n');
                        named.push_str(range);
                    }
                }
                remaining_bytes = remaining_bytes.saturating_sub(
                    drafts
                        .iter()
                        .map(|draft| draft.unit_json.len())
                        .sum::<usize>(),
                );
                pages.extend(drafts);
                let Some(next) = next else {
                    break;
                };
                let next: EvidenceRequest = serde_json::from_value(next)
                    .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
                let resolution =
                    strict_request_resolution(&next).map_err(AftDirectError::InvalidReply)?;
                let mut lowered = lower_requests(
                    &[LowerRequestInput {
                        member_id: "continuation".into(),
                        ordinal: 0,
                        request: next,
                        resolution,
                    }],
                    &LoweringContext {
                        repository_root: snapshot.consult.repository_root(),
                        resolved_scope: serde_json::from_str::<Value>(
                            &snapshot.consult.resolved_scope_json,
                        )
                        .ok()
                        .and_then(|scope| {
                            scope.get("root").and_then(Value::as_str).map(str::to_owned)
                        })
                        .unwrap_or_else(|| snapshot.consult.caller_directory.clone()),
                    },
                );
                let Some(next) = lowered.requests.pop() else {
                    break;
                };
                if next.kind == kind || remaining_bytes == 0 {
                    break;
                }
                kind = next.kind;
            }
            return Ok(pages);
        }
        let session = format!(
            "alfonso:consult-{}-r{}",
            snapshot.consult.consult_id, snapshot.consult.round
        );
        let includes = parse_evidence_includes(&snapshot.consult)
            .map_err(|error| AftDirectError::InvalidReply(error.message))?;
        // Tracked follow-ups use a clean evidence-head checkout for both AFT and
        // snippet reads. The panel checkout may have an excerpt over the same path;
        // attachment origins and their whole-file include charges do not apply.
        let checkout_kind = rebase_deterministic_request_kind(
            &request.kind,
            Path::new(&snapshot.consult.repository_root()),
            frozen_root,
        )
        .ok()
        .filter(|kind| {
            let Some(path) = follow_up_path(kind)
                .map(Path::new)
                .filter(|path| path.is_file())
            else {
                return false;
            };
            let Some(head) = snapshot.consult.evidence_head_sha.as_deref() else {
                return false;
            };
            let Ok(relative) = path.strip_prefix(frozen_root) else {
                return false;
            };
            tracked_include_kind(frozen_root, head, relative)
                .ok()
                .flatten()
                == Some(false)
        });
        let origin = if checkout_kind.is_some() {
            None
        } else {
            include_follow_up_origin(&snapshot.consult, &includes, &request.kind)
                .map_err(|error| AftDirectError::InvalidReply(error.message))?
        };
        // AFT can resolve a symbol into another file, so check the whole tracked
        // tree, not just the requested path. Identical whole-file includes need
        // no second checkout; excerpt or edited-file overlays do.
        let tracked_overlay = if checkout_kind.is_some() {
            let head = snapshot
                .consult
                .evidence_head_sha
                .as_deref()
                .ok_or_else(|| {
                    AftDirectError::InvalidReply("tracked follow-up has no evidence head".into())
                })?;
            !foreign_evidence_git(
                frozen_root,
                &[
                    "diff",
                    "--name-only",
                    "--no-ext-diff",
                    "--no-textconv",
                    head,
                    "--",
                ],
            )
            .map_err(|error| AftDirectError::InvalidReply(error.message))?
            .is_empty()
        } else {
            false
        };
        let checkout_root = if tracked_overlay {
            Some(
                self.tracked_follow_up_root(ports, &snapshot.consult)
                    .await
                    .map_err(|error| AftDirectError::InvalidReply(error.message))?,
            )
        } else {
            None
        };
        let root = checkout_root
            .as_deref()
            .or_else(|| origin.as_ref().map(|(root, _)| root.as_path()))
            .unwrap_or(frozen_root);
        let kind = match (&checkout_kind, &origin) {
            (Some(kind), _) => rebase_deterministic_request_kind(kind, frozen_root, root)?,
            (_, Some((_, kind))) => kind.clone(),
            (_, None) => match self.materialize_frozen_follow_up_request(
                ports,
                snapshot,
                &request.kind,
                frozen_root,
            )? {
                Some(kind) => kind,
                None => rebase_deterministic_request_kind(
                    &request.kind,
                    Path::new(&snapshot.consult.caller_directory),
                    root,
                )
                .map_err(|_| {
                    AftDirectError::InvalidReply(format!(
                        "not in frozen evidence or include origin {}",
                        follow_up_path(&request.kind).unwrap_or(&request.key)
                    ))
                })?,
            },
        };
        let mut frozen = Vec::new();
        if let Some(path) = follow_up_path(&kind) {
            if !Path::new(path).is_file() && !root.join(path).is_file() {
                return Err(AftDirectError::InvalidReply(format!(
                    "not in frozen evidence or include origin {}",
                    follow_up_path(&request.kind).unwrap_or(path)
                )));
            }
            if origin.is_some() {
                frozen = freeze_origin_follow_up(&snapshot.consult, root, path)?;
            }
        }
        let mut drafts = match &kind {
            ResolvedRequestKind::Read {
                path,
                start_line,
                end_line,
            } => {
                let capped_end = (*end_line)
                    .min(start_line.saturating_add(MAX_READ_HARD_LINE_CEILING.saturating_sub(1)));
                let requested_max_tokens = request
                    .contributions
                    .iter()
                    .filter_map(|contribution| contribution.max_tokens)
                    .min();
                let remaining_package_budget = self
                    .remaining_consult_package_budget(ports, snapshot, frozen_root)
                    .map_err(|error| AftDirectError::InvalidReply(error.message))?;
                let max_tokens =
                    snippet_token_ceiling(remaining_package_budget, requested_max_tokens);
                let arguments = json!({
                    "filePath": path,
                    "startLine": start_line,
                    "endLine": capped_end,
                });
                client
                    .call(root, &session, "read", arguments.clone())
                    .await?;
                let resolved = read_snippet_from_root_with_metadata(
                    root,
                    path,
                    *start_line,
                    capped_end,
                    Some(max_tokens as u32),
                )
                .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
                evidence_draft(
                    root,
                    EvidencePayload::Snippet(SnippetEvidence {
                        path: path.clone(),
                        lang: String::new(),
                        start_line: *start_line,
                        end_line: resolved.actual_end_line,
                        content_sha256: String::new(),
                        truncated: resolved
                            .text
                            .lines()
                            .any(|line| line.starts_with(TRUNCATION_MARKER_PREFIX)),
                        complete: Some(
                            *start_line == 1
                                && resolved.actual_end_line as usize >= resolved.total_lines
                                && !resolved
                                    .text
                                    .lines()
                                    .any(|line| line.starts_with(TRUNCATION_MARKER_PREFIX)),
                        ),
                        omitted_line_ranges: mechanical_omitted_ranges(
                            *start_line,
                            resolved.actual_end_line,
                            resolved.total_lines,
                            &resolved.text,
                        ),
                        text: resolved.text,
                        file_total_lines: resolved.total_lines as u32,
                        source_sha256: Some(resolved.source_sha256),
                    }),
                    "read",
                    arguments,
                )
                .map(|draft| vec![draft])
            }
            ResolvedRequestKind::Symbol {
                operation,
                symbol,
                path,
            } => {
                let (tool, arguments) = match operation {
                    EvidenceRequestType::Outline => ("outline", json!({ "target": path })),
                    _ => ("zoom", json!({ "filePath": path, "symbols": symbol })),
                };
                let reply = client.call(root, &session, tool, arguments.clone()).await?;
                if origin.is_some() {
                    let mut objects = Vec::new();
                    collect_reply_objects(
                        structured_reply(&reply).map_err(AftDirectError::InvalidReply)?,
                        &mut objects,
                    );
                    for object in objects {
                        if let Some(path) = object.get("path").and_then(Value::as_str) {
                            frozen.extend(freeze_origin_follow_up(&snapshot.consult, root, path)?);
                        }
                    }
                }
                signature_drafts_from_reply(root, symbol, path, tool, arguments, &reply)
                    .map_err(AftDirectError::InvalidReply)
            }
            ResolvedRequestKind::Callgraph { op, symbol, depth } => {
                let (file_path, symbol) = symbol.split_once('#').ok_or_else(|| {
                    AftDirectError::InvalidReply("callgraph target must be path#symbol".to_string())
                })?;
                let arguments =
                    json!({ "op": op, "filePath": file_path, "symbol": symbol, "depth": depth });
                let reply = client
                    .call(root, &session, "callgraph", arguments.clone())
                    .await?;
                relation_drafts_from_reply(root, "callgraph", arguments, &reply)
                    .map_err(AftDirectError::InvalidReply)
            }
            ResolvedRequestKind::Git {
                fact,
                git_ref,
                path,
                ..
            } => git_fact_draft(root, fact, git_ref, path.as_deref())
                .map(|draft| vec![draft])
                .map_err(AftDirectError::InvalidReply),
            ResolvedRequestKind::Search { .. }
            | ResolvedRequestKind::NeedsSearchResolution { .. } => {
                Err(AftDirectError::InvalidReply(
                    "interpretive request reached deterministic lane".into(),
                ))
            }
        }?;
        if checkout_root.is_some() {
            // Evidence cites repository paths, not the private source checkout's
            // location, which is reclaimed when the consult ends. Source arguments
            // still record the actual AFT request for provenance.
            for draft in &mut drafts {
                let mut unit: Value = serde_json::from_str(&draft.unit_json)
                    .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
                if let Some(path) = unit.get("path").and_then(Value::as_str) {
                    if let Ok(relative) = Path::new(path).strip_prefix(root) {
                        unit["path"] = json!(relative);
                    }
                }
                draft.source_fingerprint =
                    evidence_source_fingerprint(&unit).map_err(AftDirectError::InvalidReply)?;
                draft.unit_json = serde_json::to_string(&unit)
                    .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
            }
        }
        if !frozen.is_empty() {
            for file in &frozen {
                let source = file.record.foreign.as_ref().ok_or_else(|| {
                    AftDirectError::InvalidReply(format!(
                        "evidence include record {} lacks origin",
                        file.record.path
                    ))
                })?;
                let bytes = std::fs::read(prefrontal_core::stored_path::resolve_stored_path(
                    &source.original_path,
                ))
                .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
                if format!("{:x}", Sha256::digest(&bytes)) != file.record.sha256 {
                    return Err(AftDirectError::InvalidReply(format!(
                        "include origin {} changed during the AFT read",
                        source.original_path
                    )));
                }
            }
            frozen.sort_by(|a, b| a.record.path.cmp(&b.record.path));
            frozen.dedup_by(|a, b| a.record.path == b.record.path);
            let records = ports
                .store()
                .list_consult_evidence(&snapshot.consult.consult_id, None)
                .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
            let mut counted = frozen.clone();
            for record in records.iter().filter(|record| record.kind == "include") {
                let unit = evidence_record_to_unit(record).map_err(AftDirectError::InvalidReply)?;
                if let EvidencePayload::Include(include) = unit.payload {
                    if !counted.iter().any(|file| file.record.path == include.path) {
                        let prompt_named = includes
                            .iter()
                            .any(|record| record.path == include.path && record.prompt_named);
                        counted.push(FrozenEvidenceInclude {
                            record: EvidenceIncludeRecord {
                                path: include.path,
                                sha256: include.sha256,
                                bytes: include.bytes,
                                file_sha256: None,
                                file_bytes: None,
                                placed_bytes: include.placed_bytes,
                                prompt_named,
                                foreign: None,
                                selection: None,
                                image: false,
                                skip_reason: None,
                            },
                            bytes: include.text.into_bytes(),
                        });
                    }
                }
            }
            enforce_evidence_include_total(&counted)
                .map_err(|error| AftDirectError::InvalidReply(error.message))?;
            // Freeze whole source bytes alongside the requested excerpt so later
            // readers can verify its digest without returning to the live origin.
            drafts.extend(
                frozen_include_evidence_drafts(&PreparedEvidenceSnapshot {
                    draft_evidence_paths: None,
                    package_ceiling_estimates: BTreeMap::new(),
                    comparison: None,
                    head_sha: snapshot
                        .consult
                        .evidence_head_sha
                        .clone()
                        .unwrap_or_default(),
                    revision: snapshot.consult.evidence_ref.clone(),
                    includes: frozen,
                    named_paths: Vec::new(),
                })
                .map_err(|error| AftDirectError::InvalidReply(error.message))?,
            );
            // The request publisher may omit an over-budget suffix. Require the
            // full result to fit so it cannot publish an excerpt without its freeze.
            if let Some(ceiling) = self
                .frozen_panel_package_ceiling(ports, snapshot)
                .map_err(|error| AftDirectError::InvalidReply(error.message))?
            {
                let mut units = records
                    .iter()
                    .map(evidence_record_to_unit)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(AftDirectError::InvalidReply)?;
                for (index, draft) in drafts.iter().enumerate() {
                    let mut value: Value = serde_json::from_str(&draft.unit_json)
                        .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
                    value["id"] = json!(format!(
                        "ev-{}",
                        snapshot.consult.next_unit_seq + index as i64
                    ));
                    units.push(
                        serde_json::from_value(value)
                            .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?,
                    );
                }
                let watermark = snapshot
                    .panel_round
                    .as_ref()
                    .map_or(0, |panel| panel.evidence_watermark as usize);
                let view =
                    render_consult_member_view(&snapshot.consult, &units, watermark, frozen_root);
                if estimate_tokens(&view.package) + estimate_tokens(&view.correction_digest)
                    > ceiling.tokens
                {
                    return Err(AftDirectError::InvalidReply(format!("evidence_include_exceeds_budget: follow-up evidence cannot fit whole within {} tokens", ceiling.tokens)));
                }
            }
        }
        Ok(drafts)
    }

    pub fn materialize_frozen_follow_up_request(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        kind: &ResolvedRequestKind,
        root: &Path,
    ) -> Result<Option<ResolvedRequestKind>, AftDirectError> {
        let Some(path) = follow_up_path(kind) else {
            return Ok(None);
        };
        let repository = PathBuf::from(snapshot.consult.repository_root());
        let requested =
            prefrontal_core::stored_path::resolve_stored_path(if Path::new(path).is_absolute() {
                PathBuf::from(path)
            } else {
                repository.join(path)
            });
        let records = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
        for record in records.iter().filter(|record| record.kind == "include") {
            let unit = evidence_record_to_unit(record).map_err(|error| {
                AftDirectError::InvalidReply(format!(
                    "evidence include record {}: {error}",
                    record.unit_id
                ))
            })?;
            let EvidencePayload::Include(include) = unit.payload else {
                continue;
            };
            let original = unit
                .source
                .args
                .pointer("/foreign/originalPath")
                .and_then(Value::as_str)
                .map(prefrontal_core::stored_path::resolve_stored_path)
                .unwrap_or_else(|| {
                    prefrontal_core::stored_path::resolve_stored_path(
                        repository.join(&include.path),
                    )
                });
            if original != requested && path != include.path {
                continue;
            }
            let relative = include_repo_relative(
                root,
                &prefrontal_core::stored_path::resolve_stored_path(root.join(&include.path)),
            )
            .map_err(|error| AftDirectError::InvalidReply(error.message))?;
            let destination = root.join(relative);
            if format!("{:x}", Sha256::digest(include.text.as_bytes())) != include.sha256 {
                return Err(AftDirectError::InvalidReply(format!(
                    "evidence include record {} digest mismatch",
                    record.unit_id
                )));
            }
            let mut parent = root.to_path_buf();
            for component in destination
                .strip_prefix(root)
                .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?
                .components()
            {
                parent.push(component);
                if parent
                    .symlink_metadata()
                    .is_ok_and(|metadata| metadata.file_type().is_symlink())
                {
                    return Err(AftDirectError::InvalidReply(format!(
                        "frozen evidence include {} crosses a symlink",
                        include.path
                    )));
                }
            }
            std::fs::create_dir_all(destination.parent().ok_or_else(|| {
                AftDirectError::InvalidReply("frozen include has no parent".into())
            })?)
            .and_then(|_| {
                prefrontal_base::tracked_io::write(
                    prefrontal_core::write_ledger::Domain::EvidenceFreeze,
                    &snapshot.consult.consult_id,
                    &destination,
                    include.text,
                )
            })
            .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
            let mut kind = kind.clone();
            match &mut kind {
                ResolvedRequestKind::Read { path, .. }
                | ResolvedRequestKind::Symbol { path, .. } => {
                    *path = destination.to_string_lossy().into_owned()
                }
                _ => unreachable!(),
            }
            return Ok(Some(kind));
        }
        Ok(None)
    }

    /// Give a just-promoted spec refire its source's evidence when it may use it. A
    /// refire that runs panel rounds gathers again at the inherited pinned commit
    /// instead of copying the source's package: its draft carries the chair rulings,
    /// and a ruling can move the design onto a surface the source never gathered
    /// (one moved host reads to a service API the package held nothing about). Only
    /// a mint-only refire, which runs no round, keeps the source's evidence.
    pub fn adopt_refire_source_evidence(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Result<(), ManagerOpError> {
        if !spec_refire_copies_source_evidence(consult) {
            return Ok(());
        }
        let Some(source_id) = evidence_reused_from_prompt(&consult.prompt_json) else {
            return Ok(());
        };
        let source = ports
            .store()
            .get_consult(&source_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::corrupt(format!("reused evidence source {source_id} disappeared"))
            })?;
        let source_head = source.evidence_head_sha.ok_or_else(|| {
            ManagerOpError::corrupt(format!(
                "reused evidence source {source_id} lost its head pin"
            ))
        })?;
        ports
            .store()
            .reuse_consult_evidence(&source_id, &consult.consult_id, &source_head, now_ms())
            .map_err(ManagerOpError::store)?;
        Ok(())
    }
}

fn largest_files(files: &[(&str, u64)]) -> Vec<Value> {
    let mut sorted = files.to_vec();
    sorted.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(right.0)));
    sorted
        .iter()
        .take(SIZE_REFUSAL_LISTED)
        .map(|(path, bytes)| json!({"path":path,"bytes":bytes}))
        .collect()
}

/// The largest files of an oversized set with their sizes, a count of the
/// rest, and (after the separator) every file, largest first.
pub fn size_refusal_listing(files: &[(&str, u64)]) -> String {
    let mut sorted = files.to_vec();
    sorted.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(right.0)));
    let named = sorted
        .iter()
        .take(SIZE_REFUSAL_LISTED)
        .map(|(path, bytes)| {
            format!(
                "{path} ({} bytes, ~{} tokens)",
                grouped_evidence_size(*bytes),
                grouped_evidence_size(crate::consult::named_paths::estimated_tokens(*bytes))
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let rest = sorted.len().saturating_sub(SIZE_REFUSAL_LISTED);
    let rest = if rest == 0 {
        String::new()
    } else {
        format!("; and {rest} smaller files")
    };
    let full = sorted
        .iter()
        .map(|(path, bytes)| {
            format!(
                "{path} | {bytes} | ~{}\n",
                crate::consult::named_paths::estimated_tokens(*bytes)
            )
        })
        .collect::<String>();
    format!(
        "Largest files: {named}{rest}{SIZE_REFUSAL_FULL_LIST}# Evidence set refused for size\n\n{} files, {} bytes\n\npath | bytes | tokens (estimated)\n{full}",
        sorted.len(),
        sorted.iter().map(|(_, bytes)| *bytes).sum::<u64>()
    )
}

fn log_deferred_intake_capacity(class: &str) {
    eprintln!("[{PREFRONTAL_MODULE_ID}] {class} panel capacity is temporarily unavailable at evidence intake; checking capacity in the consult drive");
}

fn spec_include_intake_refusal(
    estimate: &prefrontal_core::consult::PackageCeilingEstimate,
    baseline: Option<&prefrontal_base::routing_cooldown::RouteSelectPanelResult>,
    mut facts: Value,
    package_tokens: usize,
) -> ManagerOpError {
    use crate::consult::panel_seating::{
        spec_capacity_headline, SpecRoutingShortfall, SPEC_PACKAGE_FACTS_MARKER,
    };

    let requested = estimate.panel_width.max(1);
    let without_package_short =
        baseline.is_some_and(|panel| panel.members.len() < requested.min(2));
    let baseline_shortfall = baseline.and_then(|panel| panel.shortfall.as_ref());
    let now = now_ms();
    let summary = SpecRoutingShortfall::new(
        estimate.shortfall.as_ref(),
        requested.saturating_sub(estimate.seated_members),
        without_package_short,
        now,
    );
    let baseline_summary = SpecRoutingShortfall::new(
        baseline_shortfall.filter(|_| without_package_short),
        requested.saturating_sub(baseline.map_or(0, |panel| panel.members.len())),
        without_package_short,
        now,
    );
    let ceiling = estimate
        .ceiling
        .as_ref()
        .filter(|ceiling| ceiling.tokens < package_tokens);
    let size = summary.has_size()
        || ceiling.is_some()
        || (baseline.is_some() && !without_package_short && !summary.has_capacity());
    let capacity = summary.has_capacity() || baseline_summary.has_capacity() || !size;
    let mut headline = Vec::new();
    if size {
        // Older routing replies may report package limits as prose only. The
        // unconstrained seats still give us their measured evidence ceilings.
        let baseline_ceiling = baseline
            .into_iter()
            .flat_map(|panel| &panel.members)
            .map(crate::consult::budget::member)
            .filter(|ceiling| ceiling.tokens < package_tokens)
            .max_by_key(|ceiling| ceiling.tokens);
        headline.push(summary.size_headline(
            Some(package_tokens as u64),
            ceiling.or(baseline_ceiling.as_ref()),
        ));
    }
    if capacity {
        headline.push(spec_capacity_headline(size).to_string());
    }
    let mut refusal = json!({
        "class":estimate.class,"requested":requested,"seated":estimate.seated_members,"shortfall":summary.facts(),
    });
    if let Some(ceiling) = ceiling {
        refusal["limitingSeat"] = json!(ceiling);
    }
    if baseline_summary.has_capacity() && !summary.has_capacity() {
        refusal["withoutPackageShortfall"] = baseline_summary.facts();
    }
    if let Some(at) = [summary.retry_at(), baseline_summary.retry_at()]
        .into_iter()
        .flatten()
        .min()
        .or_else(|| {
            concurrency_full_panel_error(estimate.shortfall.as_ref()).and_then(|error| {
                prefrontal_base::routing_wait::concurrency_full_error_reset(&error)
            })
        })
    {
        refusal["retryAtMs"] = json!(at);
    }
    facts["routingRefusals"] = json!([refusal]);

    // Intake refuses before the consult record is created, so log routing's full answer.
    eprintln!("[{PREFRONTAL_MODULE_ID}] spec evidence intake routing refusal: packaged={} without_package={}",
        json!(estimate.shortfall), json!(baseline_shortfall));
    let code = if size {
        "evidence_include_exceeds_budget"
    } else {
        "spec_panel_capacity_unavailable"
    };
    evidence_intake_error(
        code,
        format!("{}{SPEC_PACKAGE_FACTS_MARKER}{facts}", headline.join(" ")),
    )
}

pub fn grouped_evidence_size(value: u64) -> String {
    let digits = value.to_string();
    let mut grouped = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

/// Write the full file list a size refusal carries to the caller's report
/// directory and replace it in the message with the file's path. A message
/// with no list is returned unchanged. The file is named by its content's
/// digest because a refused fire has no consult ID yet.
pub fn publish_size_refusal_list(message: &str, caller_directory: &str) -> String {
    let Some((compact, full)) = message.split_once(SIZE_REFUSAL_FULL_LIST) else {
        return message.to_string();
    };
    let digest = format!("{:x}", Sha256::digest(full.as_bytes()));
    let directory = consult_output_directory(caller_directory, "refused-evidence");
    let name = format!("evidence-refused-{}.md", &digest[..16]);
    match write_report_file(&directory, &name, full) {
        Ok(path) => format!("{compact}; full list: {}", path.display()),
        Err(error) => format!("{compact}; the full list could not be written: {error}"),
    }
}

/// `publish_size_refusal_list` for an error, keeping its code.
pub fn publish_size_refusal_error(error: ManagerOpError, caller_directory: &str) -> ManagerOpError {
    ManagerOpError {
        code: error.code,
        message: publish_size_refusal_list(&error.message, caller_directory),
    }
}

/// Each `evidence.include` entry as the caller spelled it, relative to the
/// repository, paired with the repository-relative path it resolved to. The two
/// differ when the path runs through a symlink: bun installs
/// `packages/app/node_modules/@scope/pkg` as a link into
/// `node_modules/.bun/…`, so the frozen include is recorded under the resolved
/// path while the prompt names the spelled one. Entries that do not resolve are
/// skipped; freezing them has already refused the consult.
pub fn include_spellings(repo_root: &Path, includes: &[String]) -> Vec<(String, String)> {
    includes
        .iter()
        .filter_map(|requested| {
            let path = Path::new(requested);
            let candidate = if path.is_absolute() {
                path.to_path_buf()
            } else {
                repo_root.join(path)
            };
            let resolved = candidate.canonicalize().ok()?;
            let resolved = resolved
                .strip_prefix(repo_root)
                .ok()?
                .to_string_lossy()
                .replace('\\', "/");
            let spelled = match path.strip_prefix(repo_root) {
                Ok(relative) => relative.to_string_lossy().replace('\\', "/"),
                Err(_) if path.is_absolute() => return None,
                Err(_) => requested.trim_start_matches("./").to_string(),
            };
            Some((spelled.trim_end_matches('/').to_string(), resolved))
        })
        .collect()
}

/// Whether a path the prompt mentions is one of the frozen includes, named
/// either by its recorded path or through the spelling the caller passed in
/// `evidence.include` (a directory entry covers the files under it).
pub fn mention_is_included(
    relative: &str,
    recorded: &std::collections::HashSet<&str>,
    spellings: &[(String, String)],
) -> bool {
    recorded.contains(relative)
        || spellings.iter().any(|(spelled, resolved)| {
            let rest = if relative == spelled {
                Some("")
            } else {
                relative
                    .strip_prefix(spelled.as_str())
                    .and_then(|rest| rest.strip_prefix('/'))
            };
            rest.is_some_and(|rest| {
                let translated = if rest.is_empty() {
                    resolved.clone()
                } else if resolved.is_empty() {
                    rest.to_string()
                } else {
                    format!("{resolved}/{rest}")
                };
                recorded.contains(translated.as_str())
            })
        })
}

/// Read the files a prompt names at the pinned tree, from the pinned commit's
/// objects byte for byte as a checkout would place them, together with the
/// symbols the prompt names next to each. Reading objects instead of a checkout
/// keeps the fire reply free of a `git worktree add`, which the pump performs
/// later. A named path that is not a regular UTF-8 text file (a directory, a
/// binary, a symlink) cannot be placed as text and is left to the gatherer.
/// Nothing here refuses the consult: how much of each file is sent is decided
/// against the panel's budget afterwards. A file that can't fit it any more comes
/// without its contents.
pub fn read_prompt_named_files(
    repo_root: &Path,
    pinned_commit: &str,
    named: &[(String, prefrontal_base::commit_tree::CommitEntry)],
    existing: &[FrozenEvidenceInclude],
    symbols: &std::collections::BTreeMap<String, Vec<String>>,
) -> Vec<NamedPathCandidate> {
    let files = named
        .iter()
        .filter(|(path, entry)| {
            entry.is_file() && !existing.iter().any(|include| &include.record.path == path)
        })
        .cloned()
        .collect::<Vec<_>>();
    // Whatever else the fire reserves only makes this smaller.
    let budget = crate::consult::named_paths::named_path_budget(fire_package_ceiling(), 0);
    crate::consult::named_text::read(repo_root, pinned_commit, &files, budget)
        .into_iter()
        .map(|(path, text)| NamedPathCandidate {
            named: crate::consult::named_paths::NamedPath {
                symbols: symbols.get(&path).cloned().unwrap_or_default(),
                path,
                bytes: text.bytes,
                sha256: text.sha256,
                mode: crate::consult::named_paths::NamedPathMode::Deferred,
                notes: Vec::new(),
            },
            bytes: text.kept,
        })
        .collect()
}

/// How many tokens of evidence and prompt one panel seat is assumed to read. The panel is only
/// chosen after classification, so until then this is the limit of an unknown model.
fn fire_package_ceiling() -> usize {
    crate::consult::budget::seat("automatic selection", None, None).tokens
}

pub fn read_frozen_evidence_includes(
    root: &Path,
    records: &[EvidenceIncludeRecord],
) -> Result<Vec<FrozenEvidenceInclude>, ManagerOpError> {
    records
        .iter()
        .map(|record| {
            if record.skip_reason.is_some() {
                return Ok(FrozenEvidenceInclude {
                    record: record.clone(),
                    bytes: Vec::new(),
                });
            }
            let bytes = std::fs::read(prefrontal_core::stored_path::resolve_stored_path(
                root.join(&record.path),
            ))
            .map_err(|error| {
                ManagerOpError::executor(format!(
                    "frozen evidence include {} cannot be read: {error}",
                    record.path
                ))
            })?;
            let actual = format!("{:x}", Sha256::digest(&bytes));
            if actual != record.sha256 || bytes.len() as u64 != record.bytes {
                return Err(ManagerOpError::executor(format!(
                    "frozen evidence include {} drifted from recorded sha256 {}",
                    record.path, record.sha256
                )));
            }
            Ok(FrozenEvidenceInclude {
                record: record.clone(),
                bytes,
            })
        })
        .collect()
}

pub fn frozen_include_evidence_drafts(
    snapshot: &PreparedEvidenceSnapshot,
) -> Result<Vec<prefrontal_core::consult::EvidenceDraft>, ManagerOpError> {
    let mut drafts = snapshot
        .includes
        .iter()
        .filter(|include| include.record.is_frozen())
        .map(|include| {
            let mut source_args = json!({
                "selection": include.record.selection,
                "path": include.record.path,
                "sha256": include.record.sha256,
                "bytes": include.record.bytes,
                "fileSha256": include.record.file_sha256.as_deref().unwrap_or(&include.record.sha256),
                "fileBytes": include.record.file_bytes.unwrap_or(include.record.bytes),
            });
            if let Some(foreign) = &include.record.foreign {
                source_args["foreign"] = json!(foreign);
            }
            use base64::{engine::general_purpose::STANDARD, Engine as _};
            use prefrontal_core::evidence::types::{ImageIncludeEvidence, IncludeEvidence};
            let payload = if include.record.image {
                EvidencePayload::ImageInclude(ImageIncludeEvidence {
                    path: include.record.path.clone(),
                    sha256: include.record.sha256.clone(),
                    bytes: include.record.bytes,
                    base64_bytes: STANDARD.encode(&include.bytes),
                })
            } else {
                let text = String::from_utf8(include.bytes.clone()).map_err(|_| {
                    ManagerOpError::corrupt(format!("frozen evidence include {} is no longer UTF-8", include.record.path))
                })?;
                EvidencePayload::Include(IncludeEvidence {
                    path: include.record.path.clone(),
                    sha256: include.record.sha256.clone(),
                    bytes: include.record.bytes,
                    text,
                    truncated: include.record.placed_bytes.is_some_and(|placed| placed < include.record.bytes),
                    placed_bytes: include.record.placed_bytes,
                })
            };
            let draft = EvidenceUnitDraft {
                payload,
                source: EvidenceSource {
                    tool: "evidence.include".to_string(),
                    args: source_args,
                },
                gathered_at_git_head: snapshot.head_sha.clone(),
                supersedes: Vec::new(),
            };
            let unit_json = serde_json::to_string(&draft)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            let value = serde_json::from_str(&unit_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            let source_fingerprint = evidence_source_fingerprint(&value)
                .map_err(ManagerOpError::corrupt)?;
            Ok(prefrontal_core::consult::EvidenceDraft {
                kind: draft.kind().to_string(),
                unit_json,
                source_fingerprint,
            })
        })
        .collect::<Result<Vec<_>, ManagerOpError>>()?;
    if let Some(comparison) = &snapshot.comparison {
        let unit_json = serde_json::to_string(comparison)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let value = serde_json::from_str(&unit_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        drafts.insert(
            0,
            prefrontal_core::consult::EvidenceDraft {
                kind: comparison.kind().to_string(),
                source_fingerprint: evidence_source_fingerprint(&value)
                    .map_err(ManagerOpError::corrupt)?,
                unit_json,
            },
        );
    }
    Ok(drafts)
}

pub fn comparison_tokens(draft: Option<&EvidenceUnitDraft>) -> usize {
    draft
        .map(|draft| {
            crate::consult::named_paths::estimated_tokens(
                serde_json::to_string(draft).unwrap_or_default().len() as u64,
            ) as usize
        })
        .unwrap_or(0)
}

pub fn comparison_unit_tokens(units: &[EvidenceUnit]) -> usize {
    units
        .iter()
        .filter(|unit| unit.source.tool == crate::consult::comparison::SOURCE_TOOL)
        .map(|unit| {
            crate::consult::named_paths::estimated_tokens(
                serde_json::to_string(unit).unwrap_or_default().len() as u64,
            ) as usize
        })
        .sum()
}

pub fn seed_frozen_include_evidence(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    consult_id: &str,
    snapshot: &PreparedEvidenceSnapshot,
) -> Result<(), ManagerOpError> {
    let drafts = frozen_include_evidence_drafts(snapshot)?;
    let split = usize::from(snapshot.comparison.is_some());
    if split > 0 {
        store
            .seed_comparison_evidence(consult_id, &drafts[..split], now_ms())
            .map_err(ManagerOpError::store)?;
    }
    store
        .seed_include_evidence(consult_id, &drafts[split..], now_ms())
        .map(|_| ())
        .map_err(ManagerOpError::store)
}

pub fn recorded_include_token_estimate(consult: &ConsultRecord) -> Result<usize, ManagerOpError> {
    let includes = parse_evidence_includes(consult)?;
    Ok(includes
        .iter()
        .filter(|record| record.is_text())
        .fold(0usize, |total, include| {
            total.saturating_add(
                crate::consult::named_paths::estimated_tokens(include.bytes) as usize
            )
        }))
}

/// The panel classes a fire could be classified into, in the upper-case form
/// the roster lookup expects. A spec fire is always the spec class; a diagnostic
/// class override pins one; otherwise the classifier may pick any verdict class.
pub fn fire_candidate_classes(params: &AthenaConsultParams, spec: bool) -> Vec<String> {
    if spec {
        return vec!["SPEC".to_string()];
    }
    if let Some(class) = params
        .panel_spec_override
        .as_ref()
        .and_then(|override_| override_.get("class"))
        .and_then(Value::as_str)
    {
        return vec![class.trim().to_ascii_uppercase()];
    }
    ["AUDIT", "DESIGN_REVIEW", "DIAGNOSE", "EVALUATE", "EXPLAIN"]
        .into_iter()
        .map(str::to_string)
        .collect()
}

/// Estimated tokens of files given as (path, bytes), by the package ceiling's
/// bytes-to-tokens estimate.
pub fn named_file_token_estimate(files: &[(&str, u64)]) -> usize {
    files.iter().fold(0usize, |total, (_, bytes)| {
        total.saturating_add(crate::consult::named_paths::estimated_tokens(*bytes) as usize)
    })
}

/// The refusal text for `evidence.include` files that do not fit the panel's
/// package ceiling: the total, the ceiling and the seat that set it, then the
/// largest files with their sizes and the full list for the report directory
/// (see `size_refusal_listing`).
pub fn named_files_over_ceiling_message(
    files: &[(&str, u64)],
    ceiling: &prefrontal_core::consult::PackageCeiling,
) -> String {
    let total_bytes = files
        .iter()
        .fold(0u64, |total, (_, bytes)| total.saturating_add(*bytes));
    let total_tokens = files.iter().fold(0u64, |total, (_, bytes)| {
        total.saturating_add(crate::consult::named_paths::estimated_tokens(*bytes))
    });
    format!(
        "the {} files passed in evidence.include do not fit the panel whole: together {total_bytes} bytes (~{total_tokens} tokens) against a package ceiling of {}. A panel that cannot see the whole object of review does not review it: include fewer or smaller files (or extract the parts under review into one file), mention a large file in the prompt instead (a mention that does not fit is sent as the symbols named next to it, or read selectively), split the review, or seat models with larger context windows. {}",
        files.len(),
        ceiling.describe(),
        size_refusal_listing(files)
    )
}

/// The `evidence.include` files (with byte sizes) recorded on a consult row. Files
/// the prompt only mentioned are left out: they are never grounds for refusal.
pub fn recorded_named_files(consult: &ConsultRecord) -> Result<Vec<(String, u64)>, ManagerOpError> {
    let includes = parse_evidence_includes(consult)?;
    Ok(includes
        .into_iter()
        .filter(|include| !include.prompt_named && include.is_text())
        .map(|include| (include.path, include.bytes))
        .collect())
}

/// The most symbols read for one mentioned file; each is one AFT call inside the
/// consult's drive pass.
pub const NAMED_PATH_SYMBOL_LIMIT: usize = 8;

/// Older consults can mark an included file as missing even when it is attached.
/// Correct those path labels using frozen attachment metadata, so the consult detail
/// and both prompt builders identify the attached file rather than a missing one.
pub fn consult_named_paths(
    consult: &ConsultRecord,
) -> Result<Vec<crate::consult::named_paths::NamedPath>, ManagerOpError> {
    use crate::consult::named_paths::{NamedPath, NamedPathMode};
    let mut named: Vec<NamedPath> = serde_json::from_str::<Value>(&consult.prompt_json)
        .ok()
        .and_then(|envelope| envelope.get("namedPaths").cloned())
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_default();
    let (includes, skipped): (Vec<_>, Vec<_>) = parse_evidence_includes(consult)?
        .into_iter()
        .partition(EvidenceIncludeRecord::is_frozen);
    // Spec intake keeps a record for each file it skipped (an image over the
    // limits, a binary, a symlink). Such a record froze no bytes, so it reads as a
    // skipped mention, the note other intakes write for the same file.
    let mut skipped = skipped
        .into_iter()
        .map(|record| {
            let mode =
                if record.skip_reason.as_deref() == Some(NamedPathMode::SkippedSymlink.token()) {
                    NamedPathMode::SkippedSymlink
                } else {
                    NamedPathMode::SkippedBinary
                };
            let path = record
                .foreign
                .as_ref()
                .map(|source| source.original_path.clone())
                .unwrap_or_else(|| record.path.clone());
            (
                record.path,
                mention_note(path, mode, record.skip_reason.into_iter().collect()).named,
                false,
            )
        })
        .collect::<Vec<_>>();
    for mention in &mut named {
        if let Some((_, note, listed)) = skipped.iter_mut().find(|(path, note, _)| {
            note.path == mention.path
                || *path == mention.path
                || PathBuf::from(consult.repository_root()).join(path) == Path::new(&mention.path)
        }) {
            *listed = true;
            mention.mode = note.mode;
            mention.bytes = 0;
            mention.sha256 = String::new();
            mention.notes = note.notes.clone();
            continue;
        }
        if let Some(include) = includes.iter().find(|include| {
            include.path == mention.path
                || PathBuf::from(consult.repository_root()).join(&include.path)
                    == Path::new(&mention.path)
        }) {
            mention.mode = if include.foreign.is_some() {
                NamedPathMode::AttachedForeign
            } else {
                NamedPathMode::Whole
            };
            mention.bytes = include.bytes;
            mention.sha256 = include.sha256.clone();
            mention.notes = vec![format!(
                "included evidence frozen at {} (sha256 {})",
                include.path, include.sha256
            )];
            continue;
        }
        let mentioned = PathBuf::from(consult.repository_root()).join(&mention.path);
        let attached = includes
            .iter()
            .filter(|include| {
                let original = include
                    .foreign
                    .as_ref()
                    .map(|source| PathBuf::from(&source.original_path))
                    .unwrap_or_else(|| {
                        PathBuf::from(consult.repository_root()).join(&include.path)
                    });
                original.starts_with(&mentioned)
            })
            .count();
        if attached > 0 && mention.mode == NamedPathMode::NotInRepository {
            mention.mode = NamedPathMode::Whole;
            mention.notes = vec![format!("{attached} included files frozen under this path")];
            continue;
        }
        if mention.mode != NamedPathMode::NotInRepository || Path::new(&mention.path).is_absolute()
        {
            continue;
        }
        let matches = includes
            .iter()
            .filter_map(|include| {
                let source = include.foreign.as_ref()?;
                let relative = Path::new(&source.original_path)
                    .strip_prefix(&source.repository)
                    .ok()?;
                (relative == Path::new(&mention.path)).then_some((source, &include.path))
            })
            .collect::<Vec<_>>();
        if matches.len() == 1 {
            mention.mode = NamedPathMode::AttachedForeign;
            mention.notes = vec![format!(
                "attached from {} at {}",
                matches[0].0.repository, matches[0].1
            )];
        } else {
            for (source, path) in matches {
                let note = format!("candidate: {} (frozen at {path})", source.original_path);
                if !mention.notes.contains(&note) {
                    mention.notes.push(note);
                }
            }
        }
    }
    named.extend(
        skipped
            .into_iter()
            .filter(|(_, _, listed)| !listed)
            .map(|(_, note, _)| note),
    );
    Ok(named)
}

/// A mentioned file's text at the consult's pinned commit, checked against the
/// digest the fire recorded.
pub fn pinned_named_path_text(
    consult: &ConsultRecord,
    head: &str,
    named: &crate::consult::named_paths::NamedPath,
) -> Result<String, String> {
    if head.is_empty() {
        return Err("the consult has no pinned evidence commit".to_string());
    }
    let bytes = prefrontal_base::worktree::repository_tree_file_bytes(
        &consult.repository_root(),
        head,
        &named.path,
    )
    .map_err(|error| format!("cannot read it at the pinned commit: {error}"))?
    .ok_or_else(|| "it is absent from the pinned commit".to_string())?;
    if format!("{:x}", Sha256::digest(&bytes)) != named.sha256 {
        return Err("its bytes at the pinned commit differ from those read at fire".to_string());
    }
    String::from_utf8(bytes).map_err(|_| "it is not UTF-8 text".to_string())
}

/// The source arguments recorded on a placement unit: everything the consult detail and
/// the gather prompt need to say how the file was sent.
pub fn named_path_source_args(
    named: &crate::consult::named_paths::NamedPath,
    share_tokens: u64,
    mode: crate::consult::named_paths::NamedPathMode,
    sent_symbols: &[String],
    notes: &[String],
) -> Value {
    json!({
        "path": named.path,
        "sha256": named.sha256,
        "bytes": named.bytes,
        "tokens": named.tokens(),
        "shareTokens": share_tokens,
        "mode": mode.token(),
        "symbols": sent_symbols,
        "notes": notes,
    })
}

pub fn named_path_evidence_draft(
    payload: EvidencePayload,
    args: Value,
    head: &str,
) -> Result<prefrontal_core::consult::EvidenceDraft, ManagerOpError> {
    let draft = EvidenceUnitDraft {
        payload,
        source: EvidenceSource {
            tool: crate::consult::named_paths::NAMED_PATH_SOURCE_TOOL.to_string(),
            args,
        },
        gathered_at_git_head: head.to_string(),
        supersedes: Vec::new(),
    };
    let unit_json = serde_json::to_string(&draft)
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
    let value = serde_json::from_str(&unit_json)
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
    let source_fingerprint =
        evidence_source_fingerprint(&value).map_err(ManagerOpError::corrupt)?;
    Ok(prefrontal_core::consult::EvidenceDraft {
        kind: draft.payload.kind().to_string(),
        unit_json,
        source_fingerprint,
    })
}

/// Estimated tokens of the text an evidence draft carries.
pub fn evidence_draft_text_tokens(draft: &prefrontal_core::consult::EvidenceDraft) -> u64 {
    serde_json::from_str::<Value>(&draft.unit_json)
        .ok()
        .and_then(|unit| unit.get("text").and_then(Value::as_str).map(str::len))
        .map(|len| crate::consult::named_paths::estimated_tokens(len as u64))
        .unwrap_or(0)
}

/// How each prompt-mentioned file reached the panel, for the consult detail: the fire's
/// record, overlaid with the pump's placement units for the files it deferred.
/// A deferred file with no placement yet is reported as `deferred`, and a
/// mention that names no file at the pinned commit as `not_in_repository`.
pub fn named_path_placements(consult: &ConsultRecord, units: &[EvidenceUnit]) -> Vec<Value> {
    use crate::consult::named_paths::NAMED_PATH_SOURCE_TOOL;
    let named = match consult_named_paths(consult) {
        Ok(named) => named,
        Err(error) => {
            return vec![
                json!({"path": "evidence include manifest", "mode": "error", "notes": [error.message]}),
            ]
        }
    };
    named
        .into_iter()
        .map(|named| {
            units
                .iter()
                .find(|unit| {
                    unit.source.tool == NAMED_PATH_SOURCE_TOOL
                        && unit.source.args.get("path").and_then(Value::as_str)
                            == Some(named.path.as_str())
                })
                .map(|unit| unit.source.args.clone())
                .unwrap_or_else(|| {
                    json!({
                        "path": named.path,
                        "bytes": named.bytes,
                        "tokens": named.tokens(),
                        "mode": named.mode.token(),
                        "symbols": if named.mode == crate::consult::named_paths::NamedPathMode::Deferred {
                            named.symbols.clone()
                        } else {
                            Vec::new()
                        },
                        "notes": named.notes,
                    })
                })
        })
        .collect()
}

/// The gather prompt's list of mentioned files that were not sent whole, so the
/// gatherer reads the parts of them the request needs. Empty when there are none.
pub fn named_path_gather_pointers(placements: &[Value]) -> String {
    let lines = placements
        .iter()
        .filter(|placement| {
            matches!(
                placement.get("mode").and_then(Value::as_str),
                Some("symbols" | "pointer")
            )
        })
        .filter_map(|placement| {
            let path = placement.get("path")?.as_str()?;
            let bytes = placement.get("bytes").and_then(Value::as_u64).unwrap_or(0);
            let symbols = placement
                .get("symbols")
                .and_then(Value::as_array)
                .map(|symbols| {
                    symbols
                        .iter()
                        .filter_map(Value::as_str)
                        .map(|symbol| format!("`{symbol}`"))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let sent = if symbols.is_empty() {
                String::new()
            } else {
                format!(
                    "; the package already has the full source of {}",
                    symbols.join(", ")
                )
            };
            Some(format!(
                "- {path} ({bytes} bytes, ~{} tokens){sent}\n",
                crate::consult::named_paths::estimated_tokens(bytes)
            ))
        })
        .collect::<String>();
    if lines.is_empty() {
        return String::new();
    }
    format!(
        "\n\nNAMED FILES NOT SENT WHOLE: the request names these files, but they are too large to send to the panel whole. Read only the parts of them the request needs and record those:\n{lines}"
    )
}

pub fn evidence_prompt_tokens(prompt: &str) -> Vec<String> {
    crate::consult::named_paths::prompt_tokens(prompt)
}

/// Peel a `:line` or `:start-end` citation suffix off a prompt token.
///
/// `path:line` is the fleet's universal citation form: it is what the board renders
/// as a clickable target, what persona guidance tells every seat to emit for a local
/// file, and what editors accept. The suffix is not part of the filename used by
/// the tree lookup. Only a purely numeric suffix is peeled, so a path whose own
/// name contains a colon is untouched.
pub fn strip_citation_suffix(token: &str) -> &str {
    let Some((head, suffix)) = token.rsplit_once(':') else {
        return token;
    };
    if head.is_empty() || suffix.is_empty() {
        return token;
    }
    let numeric = match suffix.split_once('-') {
        Some((start, end)) => {
            !start.is_empty()
                && !end.is_empty()
                && start.chars().all(|ch| ch.is_ascii_digit())
                && end.chars().all(|ch| ch.is_ascii_digit())
        }
        None => suffix.chars().all(|ch| ch.is_ascii_digit()),
    };
    if numeric {
        head
    } else {
        token
    }
}

pub fn evidence_prompt_path(token: &str, repo_root: &Path) -> Option<String> {
    // Shell brace shorthand (`src/{a.ts,b.ts}`) names a set, not a path: taken
    // literally it refused a real prompt as the path `src/{a.ts`; expanding it would
    // pin paths the prompt never spelled out. Such tokens are left to the reader.
    if token.contains('{') || token.contains('}') {
        return None;
    }
    let token = strip_citation_suffix(token);
    // Package specs, URLs and bare package names read like paths but can never be
    // one; see non_path_reason for the forms.
    if crate::consult::named_paths::non_path_reason(token).is_some() {
        return None;
    }
    let path = Path::new(token);
    let relative = if path.is_absolute() {
        path.strip_prefix(repo_root)
            .ok()?
            .to_string_lossy()
            .replace('\\', "/")
    } else if token.contains('/') && path.extension().is_some() {
        token.trim_start_matches("./").to_string()
    } else {
        return None;
    };
    // The repository root itself (`/repo` or `/repo/`) leaves an empty path, which
    // git reads as the root tree when checking presence and then rejects as an
    // empty pathspec when reading the file, refusing the consult.
    (!relative.is_empty()).then_some(relative)
}

/// The gather phase's part in the evidence a consult's panel reviews, for
/// the consult detail: a `status` token and one readable `text` line.
///
/// `none_succeeded` is the designed fallback when every gather attempt failed:
/// `apply_attempt_fallback` marks the consult `gatherer_failed` and the panel is
/// seated on whatever the package already holds (for a spec campaign, its frozen
/// include files). The line says so plainly, so nobody reads such a review as
/// backed by gathered evidence.
pub fn gather_provenance_view(
    gather_planned: Option<bool>,
    gather_done: bool,
    gatherer_failed: bool,
    gather_attempts: &[&LlmAttemptRecord],
    include_units: usize,
    other_units: usize,
) -> Value {
    let basis = match (include_units, other_units) {
        (0, 0) => "no evidence units".to_string(),
        (includes, 0) => format!("{includes} included files only"),
        (0, others) => format!("{others} evidence units"),
        (includes, others) => {
            format!("{includes} included files and {others} other evidence units")
        }
    };
    let attempts = gather_attempts.len();
    let plural = if attempts == 1 { "" } else { "s" };
    let (status, text, by) = if gather_planned == Some(false) {
        (
            "skipped_by_plan",
            format!("gather: skipped by plan; review runs on {basis}"),
            None,
        )
    } else if gatherer_failed {
        (
            "none_succeeded",
            format!("gather: none succeeded ({attempts} attempt{plural}); review runs on {basis}"),
            None,
        )
    } else if gather_done {
        let winner = gather_attempts
            .iter()
            .rev()
            .find(|attempt| attempt.state == LlmAttemptState::Replied);
        let by = winner.map(|attempt| {
            json!({
                "attemptId": attempt.attempt_id,
                "route": frozen_attempt_route_key(attempt),
            })
        });
        let named = winner
            .map(|attempt| {
                format!(
                    " by {} ({})",
                    attempt.attempt_id,
                    frozen_attempt_route_key(attempt)
                        .unwrap_or_else(|| "unknown route".to_string())
                )
            })
            .unwrap_or_default();
        (
            "performed",
            format!("gather: performed{named}; review runs on {basis}"),
            by,
        )
    } else {
        (
            "not_finished",
            format!("gather: not finished ({attempts} attempt{plural} so far)"),
            None,
        )
    };
    let mut view = json!({
        "status": status,
        "text": text,
        "attempts": attempts,
        "includeUnits": include_units,
        "otherUnits": other_units,
    });
    let failures: Vec<Value> = gather_attempts.iter().filter_map(|attempt| {
        let error: Value = serde_json::from_str(attempt.error_json.as_deref()?).ok()?;
        Some(json!({"attemptId":attempt.attempt_id, "route":frozen_attempt_route_key(attempt), "error":error}))
    }).collect();
    if !failures.is_empty() {
        if gatherer_failed {
            let causes = failures
                .iter()
                .map(|failure| {
                    format!(
                        "{}: {}",
                        failure["attemptId"].as_str().unwrap_or_default(),
                        failure["error"]
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            view["text"] = json!(format!("{text}\nWhy each gather attempt failed:\n{causes}"));
        }
        view["failures"] = json!(failures);
    }
    if let Some(by) = by {
        view["succeededBy"] = by;
    }
    view
}

/// The `evidence.include` paths whose frozen bytes cover a dirty working-tree
/// file. A skipped record froze nothing, so its dirty file stays uncovered.
pub fn consult_dirty_check_covered_paths(
    consult: &ConsultRecord,
) -> Result<Vec<String>, ManagerOpError> {
    Ok(parse_evidence_includes(consult)?
        .into_iter()
        .filter(|record| !record.prompt_named && record.is_frozen())
        .map(|record| record.path)
        .collect())
}

pub fn consult_uncovered_dirty_paths(
    repository_directory: &str,
    included_paths: &[String],
    pinned_ref: bool,
) -> Result<Vec<String>, String> {
    if pinned_ref {
        return Ok(Vec::new());
    }
    match prefrontal_base::worktree::repository_dirty_paths_except(
        repository_directory,
        included_paths,
    ) {
        // Before the first commit every file is uncommitted, and the panel reads the
        // folder itself.
        Ok(paths)
            if !paths.is_empty()
                && prefrontal_base::worktree::repository_has_no_commit(repository_directory) =>
        {
            Ok(Vec::new())
        }
        Ok(paths) => Ok(paths),
        Err(prefrontal_base::worktree::WorktreeError::Git(error))
            if error.contains("not a git repository") =>
        {
            Ok(Vec::new())
        }
        // A question without evidence needs nothing from Git.
        Err(prefrontal_base::worktree::WorktreeError::GitUnavailable(_))
            if included_paths.is_empty() =>
        {
            Ok(Vec::new())
        }
        Err(error) => Err(format!(
            "cannot inspect repository before evidence-bearing consult fire: {error}"
        )),
    }
}

pub fn dirty_repository_refusal_reason(
    consult_id: &str,
    caller_directory: &str,
    paths: &[String],
) -> String {
    const LISTED_PATHS: usize = 20;

    let mut listing = paths
        .iter()
        .take(LISTED_PATHS)
        .map(|path| format!("- {path}"))
        .collect::<Vec<_>>();
    if paths.len() > LISTED_PATHS {
        listing.push(format!("and {} more", paths.len() - LISTED_PATHS));
    }

    // The complete set stays on disk so the bounded caller-facing list never has to cut a path.
    let full_list = paths
        .iter()
        .map(|path| format!("{path}\n"))
        .collect::<String>();
    let report_directory = Path::new(caller_directory).join(".cortexkit/prefrontal/reports");
    let report_name = format!("consult-dirty-{consult_id}.txt");
    let report_reference = match write_report_file(&report_directory, &report_name, &full_list) {
        Ok(path) => format!("Full list: {}", path.display()),
        Err(error) => format!("The full list could not be written: {error}"),
    };
    format!(
        "dirty_repository: This evidence-bearing consult cannot run while the repository has uncommitted changes outside the supplied evidence.\nUncovered dirty paths:\n{}\nTo proceed, add the paths to `evidence.include`, or pin `evidence.ref` to a commit (pinned consults skip the dirtiness check).\n{report_reference}",
        listing.join("\n")
    )
}

/// Where an evidence file's frozen bytes came from, for the evidence manifest.
pub fn evidence_include_source_label(record: &EvidenceIncludeRecord) -> &'static str {
    let freeze = record
        .selection
        .as_ref()
        .map(|selection| selection.freeze.as_str())
        .or_else(|| record.foreign.as_ref().map(|source| source.freeze.as_str()));
    match (
        freeze,
        record
            .selection
            .as_ref()
            .is_some_and(|selection| selection.untracked),
    ) {
        (Some("commit") | None, _) => "HEAD (pinned commit)",
        (Some(_), true) => "ignored or untracked (working tree)",
        (Some(_), false) => "working tree",
    }
}

/// The full list of frozen includes. File-size and digest columns identify the
/// complete frozen files; ranged rows label the separate excerpt size and digest.
pub fn render_evidence_manifest(
    consult: &prefrontal_core::consult::ConsultRecord,
    included: &[EvidenceIncludeRecord],
) -> String {
    let mut body = format!(
        "# Evidence manifest for consult {}\n\nevidence: ref {} @ {}\nevidence.include: {} files, {} bytes frozen\n\npath | file bytes | file sha256 | source\n",
        consult.consult_id,
        consult.evidence_ref.as_deref().unwrap_or("HEAD"),
        consult.evidence_head_sha.as_deref().unwrap_or("unavailable"),
        included.len(),
        included.iter().map(|record| record.bytes).sum::<u64>(),
    );
    if included.iter().any(|record| {
        record
            .selection
            .as_ref()
            .is_some_and(|selection| selection.excerpt)
    }) {
        body.push_str("For excerpts, file bytes and sha256 identify the full frozen file; excerpt bytes and sha256 identify only the attached lines.\n\n");
    }
    for record in included {
        let file_sha256 = record.file_sha256.as_deref().unwrap_or(&record.sha256);
        let file_bytes = record.file_bytes.unwrap_or(record.bytes);
        let excerpt_details = record
            .selection
            .as_ref()
            .filter(|selection| selection.excerpt)
            .map(|_| {
                format!(
                    " [excerpt bytes: {}; excerpt sha256: {}]",
                    record.bytes, record.sha256
                )
            })
            .unwrap_or_default();
        body.push_str(&format!(
            "{}{} | {} | {} | {}\n",
            evidence_include_display(record),
            excerpt_details,
            file_bytes,
            file_sha256,
            evidence_include_source_label(record)
        ));
    }
    body
}

/// Write the evidence manifest beside the consult's report and return its
/// path.
pub fn write_evidence_manifest(
    consult: &prefrontal_core::consult::ConsultRecord,
    included: &[EvidenceIncludeRecord],
) -> Result<PathBuf, String> {
    let directory = consult_output_directory(&consult.caller_directory, &consult.consult_id);
    let body = render_evidence_manifest(consult, included);
    write_report_file(
        &directory,
        &format!("consult-{}.evidence-manifest.md", consult.consult_id),
        &body,
    )
}

/// Expand only the home-prefix spelling; no shell expansion or command execution is allowed.
pub fn absolute_evidence_path(token: &str) -> Option<PathBuf> {
    let token = strip_citation_suffix(token);
    if crate::consult::named_paths::non_path_reason(token).is_some()
        || token.contains('{')
        || token.contains('}')
    {
        return None;
    }
    if let Some(rest) = token.strip_prefix("~/") {
        return prefrontal_base::user_home().map(|home| home.join(rest));
    }
    Path::new(token).is_absolute().then(|| PathBuf::from(token))
}

/// Run read-only foreign evidence queries without checkout-local hooks, monitors,
/// external diffs or optional index writes. Object reads never apply smudge filters.
fn foreign_evidence_git_command(repository: &Path, args: &[&str]) -> Command {
    let mut command = Command::git();
    command
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.untrackedCache=false",
            "--no-optional-locks",
            "--literal-pathspecs",
        ])
        .arg("-C")
        .arg(repository)
        .args(args);
    command
}

pub fn foreign_evidence_git(repository: &Path, args: &[&str]) -> Result<Vec<u8>, ManagerOpError> {
    let command = foreign_evidence_git_command(repository, args);
    let output = prefrontal_base::call_keepalive::blocking::output(command).map_err(|error| {
        evidence_intake_error(
            "evidence_path_refused",
            format!(
                "{}: git evidence query failed: {error}",
                repository.display()
            ),
        )
    })?;
    if !output.status.success() {
        return Err(evidence_intake_error(
            "evidence_path_refused",
            format!(
                "{}: git evidence query failed: {}",
                repository.display(),
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        ));
    }
    Ok(output.stdout)
}

/// Hand a blob's bytes to `read` as Git sends them. `read` returns false to stop Git, and then
/// this returns false.
pub(crate) fn stream_evidence_blob(
    repository: &Path,
    object: &str,
    time_limit: Option<std::time::Duration>,
    read: impl FnMut(&[u8]) -> bool,
) -> Result<bool, ManagerOpError> {
    use prefrontal_base::bounded_process::{run_streamed, StreamEnd};
    let failed = |detail: &str| {
        evidence_intake_error(
            "evidence_path_refused",
            format!(
                "{}: git evidence query failed: {detail}",
                repository.display()
            ),
        )
    };
    let run = run_streamed(
        foreign_evidence_git_command(repository, &["cat-file", "blob", object]),
        None,
        time_limit.map(|limit| std::time::Instant::now() + limit),
        4096,
        read,
    )
    .map_err(|error| failed(&error))?;
    match run.end {
        StreamEnd::Exited(status) if status.success() => Ok(true),
        StreamEnd::Stopped => Ok(false),
        StreamEnd::Exited(_) | StreamEnd::TimedOut => {
            Err(failed(String::from_utf8_lossy(&run.stderr).trim()))
        }
    }
}

/// Expand directories through the pinned tree, not the filesystem: unrelated
/// untracked and ignored files must never become implicit evidence attachments.
pub fn freeze_foreign_evidence(
    repository: &Path,
    requested: &Path,
    head_sha: &str,
    ranges: &[(u32, u32)],
) -> Result<Vec<FrozenEvidenceInclude>, ManagerOpError> {
    freeze_repository_evidence(repository, requested, head_sha, ranges, requested.is_dir())
}

/// Freeze `requested` against `head_sha`'s tree. `directory` says whether it
/// names a directory, decided by the caller: on disk for a path the checkout
/// has, from the commit's tree for a path only the commit has.
pub fn freeze_repository_evidence(
    repository: &Path,
    requested: &Path,
    head_sha: &str,
    ranges: &[(u32, u32)],
    directory: bool,
) -> Result<Vec<FrozenEvidenceInclude>, ManagerOpError> {
    freeze_repository_evidence_from_source(
        repository, requested, head_sha, ranges, directory, false,
    )
}

pub fn freeze_repository_evidence_from_source(
    repository: &Path,
    requested: &Path,
    head_sha: &str,
    ranges: &[(u32, u32)],
    directory: bool,
    live: bool,
) -> Result<Vec<FrozenEvidenceInclude>, ManagerOpError> {
    let checkout = if live {
        EvidenceCheckout::Live
    } else {
        EvidenceCheckout::Foreign
    };
    freeze_repository_evidence_with_images(
        repository, requested, head_sha, ranges, directory, checkout, None,
    )
}

#[derive(Clone, Copy)]
pub(crate) enum EvidenceCheckout {
    Local,
    Foreign,
    Live,
}

pub(crate) fn freeze_repository_evidence_with_images(
    repository: &Path,
    requested: &Path,
    head_sha: &str,
    ranges: &[(u32, u32)],
    directory: bool,
    checkout: EvidenceCheckout,
    mut images: Option<&mut ImageBudget>,
) -> Result<Vec<FrozenEvidenceInclude>, ManagerOpError> {
    let live = matches!(checkout, EvidenceCheckout::Live);
    let foreign = matches!(checkout, EvidenceCheckout::Foreign);
    let relative = requested.strip_prefix(repository).map_err(|_| {
        evidence_intake_error(
            "evidence_path_refused",
            format!(
                "{} escapes registered repository {}",
                requested.display(),
                repository.display()
            ),
        )
    })?;
    let relative = relative.to_string_lossy().replace('\\', "/");
    let tree = if live {
        Vec::new()
    } else {
        foreign_evidence_git(
            repository,
            &[
                "ls-tree",
                "-r",
                "-z",
                head_sha,
                "--",
                if relative.is_empty() { "." } else { &relative },
            ],
        )?
    };
    let at_checkout_head = !live
        && String::from_utf8_lossy(&foreign_evidence_git(repository, &["rev-parse", "HEAD"])?)
            .trim()
            == head_sha;
    let namespace = format!(
        ".athena-evidence/{:x}",
        Sha256::digest(repository.to_string_lossy().as_bytes())
    );
    let mut frozen = Vec::new();
    let mut files = Vec::new();
    let tracked_entries = tree
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
        .count();
    for entry in tree
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
    {
        let entry = std::str::from_utf8(entry).map_err(|_| {
            evidence_intake_error(
                "evidence_path_refused",
                "foreign evidence tree contains a non-UTF-8 path",
            )
        })?;
        let (metadata, path) = entry.split_once('\t').ok_or_else(|| {
            evidence_intake_error(
                "evidence_path_refused",
                "invalid foreign evidence tree entry",
            )
        })?;
        let mut fields = metadata.split_whitespace();
        let mode = fields.next().unwrap_or_default();
        let kind = fields.next().unwrap_or_default();
        let object = fields.next().unwrap_or_default();
        if kind == "blob" && matches!(mode, "100644" | "100755") {
            files.push((path.to_string(), Some(object.to_string())));
        } else if kind == "blob" && mode == "120000" && directory {
            // Directory includes never follow symlinks: targets can escape the repository or form cycles.
            frozen.push(skipped_evidence_include(
                format!("{namespace}/{path}"),
                Some(ForeignEvidenceSource {
                    repository: repository.to_string_lossy().into_owned(),
                    head_sha: head_sha.into(),
                    original_path: repository.join(path).to_string_lossy().into_owned(),
                    freeze: "skipped (symlink)".into(),
                }),
                "skipped (symlink)",
            ));
        } else {
            return Err(evidence_intake_error(
                "evidence_path_refused",
                format!(
                    "evidence include {} is not a regular file",
                    repository.join(path).display()
                ),
            ));
        }
    }
    if !directory && files.is_empty() {
        files.push((relative, None));
    } else if directory && tracked_entries == 0 {
        // The caller named a directory the pinned commit does not track at all
        // (an ignored snapshot of another repository, say). Naming it is as
        // explicit as naming one of its files, and a named ignored file is
        // read from disk, so its files are read from disk too. A directory the
        // commit does track still expands through the tree only, so ignored
        // build output inside a tracked directory never rides along.
        for (path, symlink) in untracked_directory_files(repository, requested, foreign)? {
            if symlink {
                frozen.push(skipped_evidence_include(
                    format!("{namespace}/{path}"),
                    Some(ForeignEvidenceSource {
                        repository: repository.to_string_lossy().into_owned(),
                        head_sha: head_sha.into(),
                        original_path: repository.join(&path).to_string_lossy().into_owned(),
                        freeze: "skipped (symlink)".into(),
                    }),
                    "skipped (symlink)",
                ));
            } else {
                files.push((path, None));
            }
        }
    }
    let mut running_bytes = 0u64;
    let whole = ranges.is_empty() || ranges == [(0, 0)];
    let admit_images = images.is_some() && whole;
    for (path, object) in files {
        let original = repository.join(&path);
        if let Some(reason) =
            crate::spec::slice_evidence::refused_secret(&original.to_string_lossy())
        {
            return Err(evidence_intake_error(
                "evidence_path_refused",
                format!("evidence include {}: {reason}", original.display()),
            ));
        }
        // Working-tree edits are edits against the checked-out HEAD. Freezing at
        // another commit (evidence pinned at an integration ref the checkout is
        // not on) reads a tracked file from that commit, never from the edits.
        // A file the commit does not track has no blob to compare against.
        let changed = if at_checkout_head && object.is_some() {
            foreign_evidence_git(
                repository,
                &[
                    "status",
                    "--porcelain",
                    "-z",
                    "--untracked-files=no",
                    "--",
                    &path,
                ],
            )?
        } else {
            Vec::new()
        };
        let blob_id = object.clone().filter(|_| changed.is_empty());
        let canonical;
        let (file, freeze) = if let Some(object) = blob_id.as_ref() {
            let file = EvidenceFile::Blob {
                repository,
                object,
                time_limit: admit_images.then_some(Duration::from_secs(30)),
            };
            (file, "commit")
        } else {
            canonical = prefrontal_core::stored_path::resolve_stored_path(&original)
                .canonicalize()
                .map_err(|error| {
                    evidence_intake_error(
                        "evidence_path_refused",
                        format!(
                            "evidence include {} cannot be resolved: {error}",
                            original.display()
                        ),
                    )
                })?;
            if !canonical.starts_with(repository) || !canonical.is_file() {
                return Err(evidence_intake_error(
                    "evidence_path_refused",
                    format!(
                        "evidence include {} is not a regular file inside the repository",
                        original.display()
                    ),
                ));
            }
            if let Some(parent) = canonical.parent().filter(|_| foreign) {
                for directory in parent.ancestors().take_while(|path| *path != repository) {
                    refuse_nested_evidence_checkout(directory)?;
                }
            }
            if let Some(reason) =
                crate::spec::slice_evidence::refused_secret(&canonical.to_string_lossy())
            {
                return Err(evidence_intake_error(
                    "evidence_path_refused",
                    format!("evidence include {}: {reason}", original.display()),
                ));
            }
            let file = EvidenceFile::Disk {
                path: &canonical,
                original: &original,
            };
            (file, "bytes")
        };
        let source = |freeze: &str| ForeignEvidenceSource {
            repository: repository.to_string_lossy().into_owned(),
            head_sha: head_sha.into(),
            original_path: original.to_string_lossy().into_owned(),
            freeze: freeze.into(),
        };
        // Skip a binary inside a named directory; refuse one that was named itself.
        let skipped_binary = || {
            if directory {
                return Ok(skipped_evidence_include(
                    format!("{namespace}/{path}"),
                    Some(source("skipped (binary)")),
                    "skipped (binary)",
                ));
            }
            Err(evidence_intake_error(
                "evidence_include_binary",
                format!("evidence include {} is binary", original.display()),
            ))
        };
        // Nothing makes up for a text that is over the limit by itself, so refuse it right away.
        let refuse_over_limit =
            |frozen: &[FrozenEvidenceInclude], bytes: u64, selection: Option<EvidenceSelection>| {
                let mut include = skipped_evidence_include(
                    format!("{namespace}/{path}"),
                    Some(source(freeze)),
                    "",
                );
                include.record.bytes = bytes;
                include.record.selection = selection;
                refuse_include_over_limit(frozen, &include.record)
            };
        let (bytes, file_sha256, file_bytes, is_image, mut selection) = if whole {
            let selection = |total_lines| EvidenceSelection {
                excerpt: false,
                ranges: Vec::new(),
                total_lines,
                blob_id: blob_id.clone(),
                freeze: freeze.to_string(),
                notes: Vec::new(),
                untracked: false,
            };
            match file.read_whole()? {
                WholeFile::OverLimit { start, .. }
                    if admit_images && has_image_signature(&start) =>
                {
                    frozen.push(skipped_evidence_include(
                        format!("{namespace}/{path}"),
                        Some(source(IMAGE_TOO_LARGE)),
                        IMAGE_TOO_LARGE,
                    ));
                    continue;
                }
                WholeFile::OverLimit { start, .. } if starts_binary(&start) => {
                    frozen.push(skipped_binary()?);
                    continue;
                }
                WholeFile::OverLimit { bytes, .. } => {
                    return Err(refuse_over_limit(&frozen, bytes, None));
                }
                WholeFile::Bytes(bytes) => {
                    let size = bytes.len() as u64;
                    let is_image = admit_images && has_image_signature(&bytes);
                    if is_image {
                        if let Some(reason) = images
                            .as_deref_mut()
                            .and_then(|budget| budget.skip_reason(&original, size))
                        {
                            frozen.push(skipped_evidence_include(
                                format!("{namespace}/{path}"),
                                Some(source(reason)),
                                reason,
                            ));
                            continue;
                        }
                    } else if bytes.contains(&0) || std::str::from_utf8(&bytes).is_err() {
                        frozen.push(skipped_binary()?);
                        continue;
                    }
                    let sha256 = format!("{:x}", Sha256::digest(&bytes));
                    let mut selection = selection(if is_image { 0 } else { count_lines(&bytes) });
                    if !is_image && !ranges.is_empty() {
                        selection
                            .notes
                            .push("whole-file include wins over range includes".into());
                    }
                    (bytes, sha256, size, is_image, selection)
                }
            }
        } else {
            let lines = file.read_lines(ranges)?;
            let (sha256, size) = (lines.file_sha256(), lines.file_bytes());
            let (lines, selection) = lines.select(blob_id.clone(), freeze).map_err(|error| {
                evidence_intake_error(
                    error.code,
                    format!("evidence include {}: {}", original.display(), error.message),
                )
            })?;
            let bytes = match lines {
                SelectedLines::Text(bytes) => bytes,
                SelectedLines::OverLimit(bytes) => {
                    return Err(refuse_over_limit(&frozen, bytes, Some(selection)));
                }
            };
            (bytes, sha256, size, false, selection)
        };
        selection.untracked = object.is_none();
        frozen.push(FrozenEvidenceInclude {
            record: EvidenceIncludeRecord {
                path: format!("{namespace}/{path}"),
                sha256: if selection.excerpt {
                    format!("{:x}", Sha256::digest(&bytes))
                } else {
                    file_sha256.clone()
                },
                bytes: bytes.len() as u64,
                file_sha256: Some(file_sha256),
                file_bytes: Some(file_bytes),
                placed_bytes: (!is_image).then_some(bytes.len() as u64),
                prompt_named: false,
                selection: Some(selection),
                foreign: Some(source(freeze)),
                image: is_image,
                skip_reason: None,
            },
            bytes,
        });
        // A named directory read from disk can be arbitrarily large; refuse as
        // soon as the set passes the limit instead of reading all of it first.
        running_bytes += frozen
            .last()
            .filter(|include| include.record.is_text())
            .map(|include| include.record.bytes)
            .unwrap_or_default();
        if running_bytes > ATHENA_EVIDENCE_INCLUDE_LIMIT {
            enforce_evidence_include_total(&frozen)?;
        }
    }
    enforce_evidence_include_total(&frozen)?;
    Ok(frozen)
}

fn refuse_nested_evidence_checkout(directory: &Path) -> Result<(), ManagerOpError> {
    match directory.join(".git").symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        _ => Err(evidence_intake_error(
            "evidence_path_refused",
            format!("{} is a Git repository of its own inside the folder you included. Include it by its own path, so that its own permission is checked.", directory.display()),
        )),
    }
}

/// The files under `directory`, which the pinned commit does not track, as
/// repository-relative paths in sorted order, each paired with whether it is a
/// symlink. Symlinks are listed, never followed, matching how directory
/// includes treat tracked symlinks; nested `.git` directories are git's own
/// bookkeeping, not evidence, and are left out.
fn untracked_directory_files(
    repository: &Path,
    directory: &Path,
    foreign: bool,
) -> Result<Vec<(String, bool)>, ManagerOpError> {
    let mut found = Vec::new();
    let mut pending = vec![prefrontal_core::stored_path::resolve_stored_path(directory)];
    while let Some(current) = pending.pop() {
        if foreign && current != repository {
            refuse_nested_evidence_checkout(&current)?;
        }
        let entries = std::fs::read_dir(&current).map_err(|error| {
            evidence_intake_error(
                "evidence_path_refused",
                format!(
                    "evidence include {} cannot be listed: {error}",
                    current.display()
                ),
            )
        })?;
        for entry in entries {
            let entry = entry.map_err(|error| {
                evidence_intake_error(
                    "evidence_path_refused",
                    format!(
                        "evidence include {} cannot be listed: {error}",
                        current.display()
                    ),
                )
            })?;
            let path = entry.path();
            if entry.file_name() == ".git" {
                continue;
            }
            let kind = entry.file_type().map_err(|error| {
                evidence_intake_error(
                    "evidence_path_refused",
                    format!(
                        "evidence include {} cannot be read: {error}",
                        path.display()
                    ),
                )
            })?;
            if kind.is_dir() {
                pending.push(path);
                continue;
            }
            if !kind.is_symlink() && !kind.is_file() {
                return Err(evidence_intake_error(
                    "evidence_path_refused",
                    format!("evidence include {} is not a regular file", path.display()),
                ));
            }
            let relative = path.strip_prefix(repository).map_err(|_| {
                evidence_intake_error(
                    "evidence_include_outside_repo",
                    format!(
                        "{} is outside repository {}",
                        path.display(),
                        repository.display()
                    ),
                )
            })?;
            let relative = relative.to_str().ok_or_else(|| {
                evidence_intake_error(
                    "evidence_path_refused",
                    format!("evidence include {} is not a UTF-8 path", path.display()),
                )
            })?;
            found.push((relative.replace('\\', "/"), kind.is_symlink()));
        }
    }
    found.sort();
    Ok(found)
}

#[cfg(test)]
mod largest_files_tests {
    use super::{largest_files, SIZE_REFUSAL_LISTED};

    #[test]
    fn a_refusal_names_the_largest_files_and_not_all_of_them() {
        let paths = (0..120)
            .map(|n| format!("src/{n:03}.rs"))
            .collect::<Vec<_>>();
        let files = paths
            .iter()
            .enumerate()
            .map(|(n, path)| (path.as_str(), n as u64))
            .collect::<Vec<_>>();
        let named = largest_files(&files);
        assert_eq!(named.len(), SIZE_REFUSAL_LISTED);
        assert_eq!(named[0]["path"], "src/119.rs");
        assert_eq!(named[0]["bytes"], 119);
    }
}
