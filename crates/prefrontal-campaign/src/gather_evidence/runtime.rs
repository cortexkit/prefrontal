//! Runtime declarations physically owned by the gather/evidence domain.

//!
//! Gather items and orchestration compile together without returning domain
//! state to the composition root.

pub use crate::gather_evidence::service_items::gather_wire_session;
pub use crate::gather_evidence::service_items::ObserveRunGuard;
pub use crate::gather_evidence::service_items::{aft_tool_catalog_from_modules, AftToolCatalog};

#[cfg(test)]
mod signature_tests;

/// The ceiling for a seated panel, read from the members' own catalog facts.
pub fn seated_panel_package_ceiling(
    members: &[Option<PanelMember>],
) -> Option<prefrontal_core::consult::PackageCeiling> {
    members
        .iter()
        .flatten()
        .map(crate::consult::budget::member)
        .min_by(|left, right| {
            left.tokens
                .cmp(&right.tokens)
                .then_with(|| left.route_key.cmp(&right.route_key))
        })
}

#[derive(Debug, Clone)]
pub struct GatherContextError {
    pub message: String,
}

pub fn canonical_gather_caller_directory(
    caller_directory: &Path,
    project_root: &Path,
) -> Result<PathBuf, String> {
    let canonical_caller = std::fs::canonicalize(caller_directory).map_err(|error| {
        format!(
            "callerDirectory {} could not be canonicalized: {error}",
            caller_directory.display()
        )
    })?;
    let canonical_project_root = std::fs::canonicalize(project_root).map_err(|error| {
        format!(
            "bound project_root {} could not be canonicalized: {error}",
            project_root.display()
        )
    })?;
    if canonical_caller != canonical_project_root {
        return Err(format!(
            "gather.context requested root (callerDirectory)={} (canonical: {}) does not match bound root (project_root)={} (canonical: {}); remedy: bind gather.context with routeProjectRoot set to the requested callerDirectory",
            caller_directory.display(),
            canonical_caller.display(),
            project_root.display(),
            canonical_project_root.display()
        ));
    }
    Ok(canonical_caller)
}

/// Read path:startLine-endLine from the gather root for a pointed snippet (model sent
/// no text). Bytes come from the same working tree the read tools serve, so the
/// stored text is exact by construction. Rejects escapes from the root.
pub fn evidence_draft(
    root: &Path,
    payload: EvidencePayload,
    tool: &str,
    arguments: Value,
) -> Result<prefrontal_core::consult::EvidenceDraft, AftDirectError> {
    let head = git_head_for_directory(root)
        .map_err(|error| AftDirectError::InvalidReply(error.message))?;
    evidence_draft_at_head(&head, payload, tool, arguments)
}

fn evidence_draft_at_head(
    head: &str,
    payload: EvidencePayload,
    tool: &str,
    arguments: Value,
) -> Result<prefrontal_core::consult::EvidenceDraft, AftDirectError> {
    let mut draft = EvidenceUnitDraft {
        payload,
        source: EvidenceSource {
            tool: tool.to_string(),
            args: arguments,
        },
        gathered_at_git_head: String::new(),
        supersedes: Vec::new(),
    };
    draft.fill_derived_fields(head);
    let unit_json = serde_json::to_string(&draft)
        .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
    let value: Value = serde_json::from_str(&unit_json)
        .map_err(|error| AftDirectError::InvalidReply(error.to_string()))?;
    let source_fingerprint =
        evidence_source_fingerprint(&value).map_err(AftDirectError::InvalidReply)?;
    Ok(prefrontal_core::consult::EvidenceDraft {
        kind: draft.payload.kind().to_string(),
        unit_json,
        source_fingerprint,
    })
}

pub fn structured_reply(reply: &Value) -> Result<&Value, String> {
    reply
        .get("structuredContent")
        .ok_or_else(|| "AFT reply has no structuredContent".to_string())
}

pub fn collect_reply_objects<'a>(
    value: &'a Value,
    out: &mut Vec<&'a serde_json::Map<String, Value>>,
) {
    match value {
        Value::Object(object) => {
            // AFT's zoom/outline symbol records ({name, kind, range, ...}) carry no
            // `path` field: the path is implicit in the request, so a symbol is
            // recognized by name+range too, and the draft builder falls back to the
            // requested path. Line fields may sit at the top level or under `range`.
            let symbol_shaped = object.contains_key("name") && object.contains_key("range");
            if object.contains_key("path")
                || (object.contains_key("from") && object.contains_key("to"))
                || symbol_shaped
            {
                out.push(object);
            }
            for (key, value) in object {
                // A collected symbol's `members` sit inside the parent's range;
                // collecting them too would duplicate the parent's coverage.
                if symbol_shaped && key == "members" {
                    continue;
                }
                collect_reply_objects(value, out);
            }
        }
        Value::Array(values) => {
            for value in values {
                collect_reply_objects(value, out);
            }
        }
        _ => {}
    }
}

pub fn reply_line(
    object: &serde_json::Map<String, Value>,
    camel: &str,
    snake: &str,
) -> Option<u32> {
    object
        .get(camel)
        .or_else(|| object.get(snake))
        .and_then(Value::as_u64)
        .and_then(|line| u32::try_from(line).ok())
        .or_else(|| {
            object
                .get("range")
                .and_then(Value::as_object)
                .and_then(|range| range.get(camel).or_else(|| range.get(snake)))
                .and_then(Value::as_u64)
                .and_then(|line| u32::try_from(line).ok())
        })
}

pub fn signature_drafts_from_reply(
    root: &Path,
    requested_symbol: &str,
    requested_path: &str,
    tool: &str,
    arguments: Value,
    reply: &Value,
) -> Result<Vec<prefrontal_core::consult::EvidenceDraft>, String> {
    signature_drafts_with_head_reader(
        root,
        requested_symbol,
        requested_path,
        tool,
        arguments,
        reply,
        git_head_for_directory,
    )
}

struct SignatureRange<'a> {
    path: &'a str,
    symbol: &'a str,
    kind: &'a str,
    start: u32,
    end: u32,
}

fn signature_drafts_with_head_reader(
    root: &Path,
    requested_symbol: &str,
    requested_path: &str,
    tool: &str,
    arguments: Value,
    reply: &Value,
    mut read_head: impl FnMut(&Path) -> Result<String, GatherContextError>,
) -> Result<Vec<prefrontal_core::consult::EvidenceDraft>, String> {
    let mut objects = Vec::new();
    collect_reply_objects(structured_reply(reply)?, &mut objects);
    let mut ranges = Vec::new();
    for object in objects {
        let path = object
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or(requested_path);
        let symbol = object
            .get("symbol")
            .or_else(|| object.get("name"))
            .and_then(Value::as_str)
            .unwrap_or(requested_symbol);
        let Some(start_line) = reply_line(object, "startLine", "start_line") else {
            continue;
        };
        let Some(end_line) = reply_line(object, "endLine", "end_line") else {
            continue;
        };
        ranges.push(SignatureRange {
            path,
            symbol,
            kind: object
                .get("kind")
                .and_then(Value::as_str)
                .unwrap_or("symbol"),
            start: start_line,
            end: end_line,
        });
    }
    if ranges.is_empty() {
        return Err("AFT symbol reply contained no path/symbol/range record".to_string());
    }

    let build = |range: SignatureRange<'_>, (text, end_line), head: &str| {
        evidence_draft_at_head(
            head,
            EvidencePayload::Signature(SignatureEvidence {
                symbol: range.symbol.to_owned(),
                symbol_kind: range.kind.to_owned(),
                path: range.path.to_owned(),
                start_line: range.start,
                end_line,
                container_chain: Vec::new(),
                text,
            }),
            tool,
            arguments.clone(),
        )
        .map_err(|error| error.to_string())
    };
    if ranges.len() > 1 {
        if let Ok(before) = read_head(root) {
            let requests: Vec<_> = ranges
                .iter()
                .map(|range| (range.path, range.start, range.end))
                .collect();
            let snippets = read_signature_ranges(root, &requests);
            if read_head(root).is_ok_and(|after| before == after) {
                return ranges
                    .into_iter()
                    .zip(snippets.map_err(|error| error.to_string())?)
                    .map(|(range, snippet)| build(range, snippet, &before))
                    .collect();
            }
        }
    }

    // A moved or unreadable HEAD cannot stamp a shared read. Retry each range
    // through the independent read-and-stamp path, with no bytes from the batch.
    ranges
        .into_iter()
        .map(|range| {
            let snippet = read_snippet_from_root(root, range.path, range.start, range.end, None)
                .map_err(|error| error.to_string())?;
            let head = read_head(root)
                .map_err(|error| AftDirectError::InvalidReply(error.message).to_string())?;
            build(range, snippet, &head)
        })
        .collect()
}

pub fn relation_endpoint(value: &Value) -> Option<RelationEndpoint> {
    let object = value.as_object()?;
    Some(RelationEndpoint {
        symbol: object.get("symbol")?.as_str()?.to_string(),
        path: object.get("path")?.as_str()?.to_string(),
        line: object.get("line")?.as_u64()?.try_into().ok()?,
    })
}

pub fn relation_drafts_from_reply(
    root: &Path,
    tool: &str,
    arguments: Value,
    reply: &Value,
) -> Result<Vec<prefrontal_core::consult::EvidenceDraft>, String> {
    let mut objects = Vec::new();
    collect_reply_objects(structured_reply(reply)?, &mut objects);
    let mut drafts = Vec::new();
    for object in objects {
        let (Some(from), Some(to)) = (
            object.get("from").and_then(relation_endpoint),
            object.get("to").and_then(relation_endpoint),
        ) else {
            continue;
        };
        let edge = match object
            .get("edge")
            .and_then(Value::as_str)
            .unwrap_or("calls")
        {
            "imports" => RelationEdge::Imports,
            "defines" => RelationEdge::Defines,
            "reads" => RelationEdge::Reads,
            "writes" => RelationEdge::Writes,
            _ => RelationEdge::Calls,
        };
        drafts.push(
            evidence_draft(
                root,
                EvidencePayload::Relation(RelationEvidence {
                    edge,
                    from,
                    to,
                    resolved: true,
                }),
                tool,
                arguments.clone(),
            )
            .map_err(|error| error.to_string())?,
        );
    }
    if drafts.is_empty() {
        return Err("AFT callgraph reply contained no from/edge/to relation".to_string());
    }
    Ok(drafts)
}

pub fn rebase_deterministic_request_kind(
    kind: &ResolvedRequestKind,
    caller_directory: &Path,
    gather_root: &Path,
) -> Result<ResolvedRequestKind, AftDirectError> {
    let rebase = |path: &str| {
        rebase_request_path_for_gather(path, caller_directory, gather_root)
            .map_err(AftDirectError::InvalidReply)
    };
    match kind {
        ResolvedRequestKind::Read {
            path,
            start_line,
            end_line,
        } => Ok(ResolvedRequestKind::Read {
            path: rebase(path)?,
            start_line: *start_line,
            end_line: *end_line,
        }),
        ResolvedRequestKind::Symbol {
            operation,
            symbol,
            path,
        } => Ok(ResolvedRequestKind::Symbol {
            operation: *operation,
            symbol: symbol.clone(),
            path: rebase(path)?,
        }),
        ResolvedRequestKind::Callgraph { op, symbol, depth } => {
            let symbol = if let Some((path, symbol_name)) = symbol.split_once('#') {
                format!("{}#{symbol_name}", rebase(path)?)
            } else {
                symbol.clone()
            };
            Ok(ResolvedRequestKind::Callgraph {
                op: op.clone(),
                symbol,
                depth: *depth,
            })
        }
        ResolvedRequestKind::Git {
            fact,
            git_ref,
            path,
            hunks,
        } => Ok(ResolvedRequestKind::Git {
            fact: fact.clone(),
            git_ref: git_ref.clone(),
            path: path.as_deref().map(rebase).transpose()?,
            hunks: hunks.clone(),
        }),
        ResolvedRequestKind::NeedsSearchResolution {
            operation,
            symbol,
            candidate_paths,
        } => Ok(ResolvedRequestKind::NeedsSearchResolution {
            operation: *operation,
            symbol: symbol.clone(),
            candidate_paths: candidate_paths
                .iter()
                .map(|path| rebase(path))
                .collect::<Result<_, _>>()?,
        }),
        ResolvedRequestKind::Search {
            lane,
            query,
            path_filter,
            offset,
        } => Ok(ResolvedRequestKind::Search {
            lane: lane.clone(),
            query: query.clone(),
            path_filter: path_filter.as_deref().map(rebase).transpose()?,
            offset: *offset,
        }),
    }
}

pub fn git_fact_draft(
    root: &Path,
    fact: &str,
    git_ref: &str,
    path: Option<&str>,
) -> Result<prefrontal_core::consult::EvidenceDraft, String> {
    prefrontal_base::git_input::refuse_option(git_ref, "git fact ref")?;
    if let Some(path) = path {
        prefrontal_base::git_input::refuse_option(path.trim_start_matches("./"), "git fact path")?;
    }
    // Requests are rebased to absolute checkout paths. Normalize them without
    // checking file existence: Git blob addresses need repository-relative paths,
    // and the requested file may exist only at a different revision.
    let relative = path
        .map(|path| {
            let requested = Path::new(path);
            let relative = if requested.is_absolute() {
                requested
                    .strip_prefix(root)
                    .map_err(|_| format!("git fact path {path} escapes the repository"))?
            } else {
                requested
            };
            if relative
                .components()
                .any(|part| matches!(part, std::path::Component::ParentDir))
            {
                return Err(format!("git fact path {path} escapes the repository"));
            }
            Ok(relative
                .to_string_lossy()
                .trim_start_matches("./")
                .to_string())
        })
        .transpose()?;
    if fact == "show" {
        if let Some(path) = relative.as_deref() {
            let commit =
                prefrontal_base::worktree::repository_ref_sha(&root.to_string_lossy(), git_ref)
                    .map_err(|error| error.to_string())?;
            let object = format!("{commit}:{path}");
            let output = Command::git()
                .args(["cat-file", "blob", &object])
                .current_dir(root)
                .output()
                .map_err(|error| format!("git helper unavailable: {error}"))?;
            if !output.status.success() {
                return Err(format!(
                    "git helper failed: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                ));
            }
            let text = String::from_utf8(output.stdout)
                .map_err(|error| format!("git blob is not UTF-8: {error}"))?;
            let lines = text.lines().count() as u32;
            return evidence_draft(
                root,
                EvidencePayload::Snippet(SnippetEvidence {
                    path: path.to_string(),
                    lang: String::new(),
                    start_line: 1,
                    end_line: lines.max(1),
                    text,
                    content_sha256: String::new(),
                    truncated: false,
                    complete: Some(true),
                    omitted_line_ranges: Vec::new(),
                    file_total_lines: lines,
                    source_sha256: None,
                }),
                "git",
                json!({"fact":fact,"ref":commit,"requestedRef":git_ref,"path":path}),
            )
            .map_err(|error| error.to_string());
        }
    }
    // Blame's path/revision parser does not preserve the path separator after
    // `--end-of-options`. Resolve its ref with the fenced verifier first and
    // pass only the immutable commit id to blame.
    let blame_commit = if fact == "blame" {
        prefrontal_base::worktree::repository_ref_sha(&root.to_string_lossy(), git_ref)
            .map_err(|error| error.to_string())?
    } else {
        String::new()
    };
    let (kind, mut args) = match fact {
        "blame" => (GitFactKind::Blame, vec!["blame", &blame_commit, "--"]),
        "diff" => (
            GitFactKind::Diff,
            vec![
                "diff",
                "--no-ext-diff",
                "--no-textconv",
                "--no-color",
                "--end-of-options",
                git_ref,
                "--",
            ],
        ),
        "diffstat" => (
            GitFactKind::Diffstat,
            vec![
                "show",
                "--stat",
                "--oneline",
                "--end-of-options",
                git_ref,
                "--",
            ],
        ),
        _ if path.is_some() => (
            GitFactKind::Commit,
            vec![
                "log",
                "-1",
                "--format=fuller",
                "--end-of-options",
                git_ref,
                "--",
            ],
        ),
        _ => (
            GitFactKind::Commit,
            vec![
                "show",
                "-s",
                "--format=fuller",
                "--end-of-options",
                git_ref,
                "--",
            ],
        ),
    };
    if let Some(path) = relative.as_deref() {
        args.push(path);
    }
    let output = Command::git()
        .arg("--literal-pathspecs")
        .args(&args)
        .current_dir(root)
        .output()
        .map_err(|error| format!("git helper unavailable: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "git helper failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    if kind == GitFactKind::Commit && output.stdout.iter().all(u8::is_ascii_whitespace) {
        return Err(format!(
            "git helper returned no commit fact for ref {git_ref}{}",
            path.map(|path| format!(" and path {path}"))
                .unwrap_or_default()
        ));
    }
    evidence_draft(
        root,
        EvidencePayload::GitFact(GitFactEvidence {
            fact: kind,
            ref_: git_ref.to_string(),
            path: path.map(str::to_string),
            line_range: None,
            text: String::from_utf8_lossy(&output.stdout).into_owned(),
        }),
        "git",
        json!({ "fact": fact, "ref": git_ref, "path": path }),
    )
    .map_err(|error| error.to_string())
}

pub fn consult_gather_context_json(
    context: &ConsultGatherRegistryContext,
    full_package_tokens: Option<usize>,
) -> Result<String, ManagerOpError> {
    let mut value = serde_json::to_value(context)
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
    if let (Some(full_package_tokens), Some(object)) = (full_package_tokens, value.as_object_mut())
    {
        object.insert(
            "packageBudgetTokens".to_string(),
            json!(full_package_tokens),
        );
    }
    serde_json::to_string(&value).map_err(|error| ManagerOpError::corrupt(error.to_string()))
}

pub fn consult_gather_registry_context(
    attempt: &LlmAttemptRecord,
) -> Result<ConsultGatherRegistryContext, EvidenceRuntimeError> {
    let context_json = attempt.registry_context_json.as_deref().ok_or_else(|| {
        EvidenceRuntimeError::Invalid("consult gather has no registry context".to_string())
    })?;
    serde_json::from_str(context_json).map_err(|error| {
        EvidenceRuntimeError::Invalid(format!(
            "consult gather registry context is invalid: {error}"
        ))
    })
}

/// Resolve consult-backed evidence against the frozen excerpt manifest before
/// attempting ordinary file reads, then validate the drafts for staging.
pub fn prepare_consult_evidence_drafts(
    context: &ConsultGatherRegistryContext,
    draft: EvidenceUnitDraft,
) -> Result<Vec<(EvidenceUnitDraft, String)>, EvidenceRuntimeError> {
    let drafts = if let EvidencePayload::Snippet(snippet) = &draft.payload {
        ensure_snippet_not_excluded(context, &snippet.path)?;
        if let Some((root, record, selection)) = frozen_excerpt_at(context, &snippet.path) {
            ensure_snippet_not_excluded(context, &record.path)?;
            let resolved = read_frozen_excerpt_snippet(
                root,
                record,
                selection,
                snippet.start_line,
                snippet.end_line,
                snippet_token_ceiling(context.max_package_tokens.unwrap_or(usize::MAX), None)
                    as u32,
            )?;
            let total_lines = resolved.total_lines;
            let mut resolved_draft = draft;
            if let EvidencePayload::Snippet(snippet) = &mut resolved_draft.payload {
                snippet.path.clone_from(&resolved.resolved_path);
            }
            stamp_resolved_snippet(&mut resolved_draft, resolved);
            split_resolved_pointed_snippet(resolved_draft, total_lines)
        } else if snippet.text.trim().is_empty() {
            let root = context.gather_root.clone().ok_or_else(|| {
                EvidenceRuntimeError::Invalid(
                    "snippet.text is empty and this gather has no root to read from; resend with the exact tool-returned bytes in text".to_string(),
                )
            })?;
            let resolved = read_snippet_from_root_with_metadata(
                &root,
                &snippet.path,
                snippet.start_line,
                snippet.end_line,
                Some(
                    snippet_token_ceiling(context.max_package_tokens.unwrap_or(usize::MAX), None)
                        as u32,
                ),
            )?;
            let total_lines = resolved.total_lines;
            let mut resolved_draft = draft;
            stamp_resolved_snippet(&mut resolved_draft, resolved);
            split_resolved_pointed_snippet(resolved_draft, total_lines)
        } else {
            let mut draft = draft;
            if let Some(root) = context.gather_root.as_deref() {
                // If the source cannot be read, retain the model-supplied extent instead
                // of rejecting otherwise usable evidence.
                let _ = verify_snippet_total_lines(&SnippetRoot::new(root), &mut draft);
            }
            vec![draft]
        }
    } else {
        vec![draft]
    };
    drafts
        .into_iter()
        .map(|mut draft| {
            if let Some(head) = context.git_head.clone() {
                draft.fill_derived_fields(&head);
            }
            validate_evidence_draft_with_context(
                &draft,
                context.git_head.as_deref(),
                context.allowed_source_tools.as_ref(),
            )?;
            let unit_json = serde_json::to_string(&draft).map_err(|error| {
                EvidenceRuntimeError::Invalid(format!("could not encode evidence unit: {error}"))
            })?;
            Ok((draft, unit_json))
        })
        .collect()
}

fn ensure_snippet_not_excluded(
    context: &ConsultGatherRegistryContext,
    path: &str,
) -> Result<(), EvidenceRuntimeError> {
    use crate::spec::evidence_paths::prefix_matches;

    let prefixes = &context.excluded_prefixes;
    if prefixes.is_empty() {
        return Ok(());
    }
    let spelling = prefrontal_core::stored_path::resolve_stored_path(path);
    let root = context.gather_root.as_deref();
    let excluded_spelling = prefix_matches(
        prefixes,
        root.and_then(|root| spelling.strip_prefix(root).ok())
            .unwrap_or(&spelling),
    );
    let excluded_resolved = !excluded_spelling
        && root.is_some_and(|root| {
            let Some(resolved) = crate::gather_evidence::snippet::resolved_snippet_path(root, path)
            else {
                return false;
            };
            let relative = resolved.strip_prefix(root).ok();
            relative.is_some_and(|path| prefix_matches(prefixes, path))
                || root
                    .canonicalize()
                    .ok()
                    .zip(resolved.canonicalize().ok())
                    .is_some_and(|(root, path)| {
                        path.strip_prefix(root)
                            .is_ok_and(|path| prefix_matches(prefixes, path))
                    })
        });
    if excluded_spelling || excluded_resolved {
        return Err(EvidenceRuntimeError::ExcludedPath(path.to_string()));
    }
    Ok(())
}

fn frozen_excerpt_at<'a>(
    context: &'a ConsultGatherRegistryContext,
    path: &str,
) -> Option<(&'a Path, &'a EvidenceIncludeRecord, &'a EvidenceSelection)> {
    let root = context.gather_root.as_deref()?;
    let (record, selection) = find_frozen_excerpt(root, path, &context.frozen_excerpts)?;
    Some((root, record, selection))
}

pub(crate) fn frozen_excerpt_manifest(
    consult: &ConsultRecord,
) -> Result<Vec<EvidenceIncludeRecord>, ManagerOpError> {
    Ok(parse_evidence_includes(consult)?
        .into_iter()
        .filter(|record| record.is_text() && record.selection.as_ref().is_some_and(|s| s.excerpt))
        .collect())
}

pub(crate) fn can_coalesce_gather_range(
    context: &ConsultGatherRegistryContext,
    path: &str,
    start: u32,
    end: u32,
) -> bool {
    ensure_snippet_not_excluded(context, path).is_ok()
        && frozen_excerpt_at(context, path).is_none_or(|(_, _, selection)| {
            selection
                .ranges
                .iter()
                .any(|&(first, last)| first <= start && end <= last)
        })
}

#[cfg(test)]
mod excerpt_tests;

pub fn git_head_for_directory(directory: &Path) -> Result<String, GatherContextError> {
    let output = Command::git()
        .arg("-C")
        .arg(prefrontal_process::git_path(directory).as_ref())
        .args(["rev-parse", "HEAD"])
        .output()
        .map_err(|error| GatherContextError {
            message: format!(
                "could not run git rev-parse in {}: {error}",
                directory.display()
            ),
        })?;
    if !output.status.success() {
        return Err(GatherContextError {
            message: format!(
                "could not resolve git HEAD in {}: {}",
                directory.display(),
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        });
    }
    let head = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if head.is_empty() {
        Err(GatherContextError {
            message: format!(
                "git rev-parse returned an empty HEAD in {}",
                directory.display()
            ),
        })
    } else {
        Ok(head)
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn git_dirty_for_directory(directory: &Path) -> Result<bool, GatherContextError> {
    let output = Command::git()
        .arg("-C")
        .arg(prefrontal_process::git_path(directory).as_ref())
        .args(["status", "--porcelain", "-z", "--untracked-files=all"])
        .output()
        .map_err(|error| GatherContextError {
            message: format!(
                "could not run git status in {}: {error}",
                directory.display()
            ),
        })?;
    if !output.status.success() {
        return Err(GatherContextError {
            message: format!(
                "could not inspect git dirty state in {}: {}",
                directory.display(),
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        });
    }
    // A rename record names two paths, and the text form renders them as one
    // `old -> new` display. Exempting the record because the string starts with
    // the cached-context prefix exempted the DESTINATION too, so moving a tracked
    // file out of that directory read as a clean tree and the gather cache kept
    // serving an answer from before the move. A record is exempt only
    // when every path it names is inside the cached-context subtree.
    let dirty =
        prefrontal_base::worktree::porcelain_z_entries(&String::from_utf8_lossy(&output.stdout))
            .iter()
            .flat_map(|entry| entry.paths.iter())
            .any(|path| !path.trim().starts_with(".cortexkit/prefrontal/context/"));
    Ok(dirty)
}

pub fn gather_allowed_source_tools(aft_tools: &[Value]) -> BTreeSet<String> {
    let mut tools: BTreeSet<String> = aft_tools
        .iter()
        .filter_map(|tool| tool.get("name").and_then(Value::as_str))
        .filter(|name| !name.trim().is_empty())
        .map(str::to_string)
        .collect();
    tools.insert("record_evidence".to_string());
    tools.insert("gather.context".to_string());
    tools
}

/// Merge overlapping and adjacent (gap <= 1 line) snippet ranges per path into
/// single ranges, so the harvester resolves each merged span with one disk read
/// and appends one evidence unit instead of re-feeding contained bytes. The
/// order of merged units follows the first appearance of any constituent range
/// in the model's output. The id and optional metadata of the first constituent are kept.
///
/// Signatures are not ranges and are not handled here: only `GatherFinalSnippet`
/// pointers from the gatherer's final JSON.
pub fn merge_overlapping_snippets(snippets: Vec<GatherFinalSnippet>) -> Vec<GatherFinalSnippet> {
    if snippets.len() <= 1 {
        return snippets;
    }
    merge_snippet_groups(&snippets, |_, _, _| true, |_, _| {})
}

pub(crate) fn merge_snippet_groups(
    snippets: &[GatherFinalSnippet],
    mut can_coalesce: impl FnMut(&str, u32, u32) -> bool,
    mut note_group: impl FnMut(&GatherFinalSnippet, &[&GatherFinalSnippet]),
) -> Vec<GatherFinalSnippet> {
    // Keep each group's original pointers for callers that need to resolve reply citations.
    let mut path_order = Vec::new();
    let mut groups = std::collections::HashMap::<&str, Vec<&GatherFinalSnippet>>::new();
    for snippet in snippets {
        let group = groups.entry(snippet.path.as_str()).or_default();
        if group.is_empty() {
            path_order.push(snippet.path.as_str());
        }
        group.push(snippet);
    }

    let mut merged = Vec::new();
    for path in path_order {
        let sorted = groups.get_mut(path).expect("group exists for path");
        // Sort constituents by (start_line, end_line) so the sweep is deterministic.
        sorted.sort_by_key(|s| (s.start_line, s.end_line));

        let mut current = sorted[0].clone();
        let mut first = 0;
        for (index, &next) in sorted.iter().enumerate().skip(1) {
            // Merge after an overlap or at most one intervening line, but do
            // not turn two valid citations into one that crosses an excerpt gap.
            let end = current.end_line.max(next.end_line);
            if next.start_line <= current.end_line.saturating_add(2)
                && can_coalesce(&path, current.start_line, end)
            {
                current.end_line = end;
            } else {
                note_group(&current, &sorted[first..index]);
                merged.push(current);
                current = next.clone();
                first = index;
            }
        }
        note_group(&current, &sorted[first..]);
        merged.push(current);
    }
    merged
}

pub(crate) fn ingest_consult_gather_final_output_with<F>(
    context: &ConsultGatherRegistryContext,
    request: &str,
    mut output: GatherFinalOutput,
    record: F,
    deferred_omissions: &mut Vec<EvidenceUnitDraft>,
) where
    F: FnMut(EvidenceUnitDraft) -> Result<(), EvidenceRuntimeError>,
{
    output.snippets = merge_snippet_groups(
        &output.snippets,
        |path, start, end| can_coalesce_gather_range(context, path, start, end),
        |_, _| {},
    );
    ingest_merged_gather_final_output_with(
        context.git_head.as_deref().unwrap_or_default(),
        request,
        &[],
        output,
        record,
        deferred_omissions,
    );
}

pub fn ingest_gather_final_output_with<F>(
    git_head: &str,
    request: &str,
    scope: &[String],
    mut output: GatherFinalOutput,
    record: F,
    deferred_omissions: &mut Vec<EvidenceUnitDraft>,
) where
    F: FnMut(EvidenceUnitDraft) -> Result<(), EvidenceRuntimeError>,
{
    output.snippets = merge_overlapping_snippets(output.snippets);
    ingest_merged_gather_final_output_with(
        git_head,
        request,
        scope,
        output,
        record,
        deferred_omissions,
    );
}

pub(crate) fn ingest_merged_gather_final_output_with<F>(
    git_head: &str,
    request: &str,
    scope: &[String],
    output: GatherFinalOutput,
    mut record: F,
    deferred_omissions: &mut Vec<EvidenceUnitDraft>,
) where
    F: FnMut(EvidenceUnitDraft) -> Result<(), EvidenceRuntimeError>,
{
    let interpretation = EvidenceUnitDraft {
        payload: EvidencePayload::Interpretation(InterpretationEvidence {
            request_as_understood: output.interpretation,
            scope_resolved: scope.to_vec(),
        }),
        source: EvidenceSource {
            tool: "gather.context".to_string(),
            args: json!({ "request": request, "scope": scope }),
        },
        gathered_at_git_head: git_head.to_string(),
        supersedes: Vec::new(),
    };
    if let Err(error) = record(interpretation) {
        record_or_defer_omission_with(
            &mut record,
            final_omission_draft(
                git_head,
                "final JSON interpretation".to_string(),
                OmissionWhy::SkippedCandidate,
                format!("The module could not record the gatherer's interpretation: {error}"),
            ),
            "final interpretation",
            deferred_omissions,
        );
    }

    for snippet in output.snippets {
        let draft = final_snippet_draft(git_head, snippet.clone());
        if let Err(error) = record(draft) {
            let omission = if let EvidenceRuntimeError::ExcludedPath(path) = &error {
                let mut omission = final_omission_draft(
                    git_head,
                    format!(
                        "{}:{}-{}",
                        snippet.path, snippet.start_line, snippet.end_line
                    ),
                    OmissionWhy::SkippedCandidate,
                    error.to_string(),
                );
                omission.source.args[crate::spec::evidence_paths::EXCLUDED_EVIDENCE_PATH_KEY] =
                    json!(path);
                omission
            } else if matches!(error, EvidenceRuntimeError::OutsideFrozenExcerpt { .. }) {
                final_omission_draft(
                    git_head,
                    format!(
                        "snippet outside the frozen excerpt {}:{}-{}",
                        snippet.path, snippet.start_line, snippet.end_line
                    ),
                    OmissionWhy::SkippedCandidate,
                    error.to_string(),
                )
            } else {
                unresolvable_snippet_omission_draft(git_head, &snippet, &error.to_string())
            };
            record_or_defer_omission_with(
                &mut record,
                omission,
                "skipped final snippet",
                deferred_omissions,
            );
        }
    }

    for omission in output.omissions {
        record_or_defer_omission_with(
            &mut record,
            model_final_omission_draft(git_head, omission),
            "final omission",
            deferred_omissions,
        );
    }
}

pub fn final_snippet_draft(git_head: &str, snippet: GatherFinalSnippet) -> EvidenceUnitDraft {
    let args = json!({
        "path": snippet.path,
        "startLine": snippet.start_line,
        "endLine": snippet.end_line,
        "authoredBy": "model",
        (REPLY_SNIPPET_ID_KEY): snippet.id,
    });
    let path = args["path"].as_str().unwrap_or_default().to_string();
    let start_line = args["startLine"].as_u64().unwrap_or_default() as u32;
    let end_line = args["endLine"].as_u64().unwrap_or_default() as u32;
    EvidenceUnitDraft {
        payload: EvidencePayload::Snippet(SnippetEvidence {
            path,
            lang: snippet.language.unwrap_or_default(),
            start_line,
            end_line,
            content_sha256: String::new(),
            text: String::new(),
            // Filled at pointer resolution when the module reads the bytes.
            file_total_lines: 0,
            complete: snippet.complete,
            truncated: false,
            omitted_line_ranges: Vec::new(),
            source_sha256: None,
        }),
        source: EvidenceSource {
            tool: "gather.context".to_string(),
            args,
        },
        gathered_at_git_head: git_head.to_string(),
        supersedes: Vec::new(),
    }
}

pub fn model_final_omission_draft(
    git_head: &str,
    omission: GatherFinalOmission,
) -> EvidenceUnitDraft {
    EvidenceUnitDraft {
        payload: EvidencePayload::Omission(OmissionEvidence {
            what: omission.what,
            why: omission.why,
            detail: omission.detail,
        }),
        source: EvidenceSource {
            tool: "gather.context".to_string(),
            args: json!({
                "authoredBy": "model",
                "replyOmissionId": omission.id,
            }),
        },
        gathered_at_git_head: git_head.to_string(),
        supersedes: Vec::new(),
    }
}

pub fn unresolvable_snippet_omission_draft(
    git_head: &str,
    snippet: &GatherFinalSnippet,
    error: &str,
) -> EvidenceUnitDraft {
    final_omission_draft(
        git_head,
        format!(
            "unresolvable snippet {}:{}-{}",
            snippet.path, snippet.start_line, snippet.end_line
        ),
        OmissionWhy::SkippedCandidate,
        format!("The gatherer pointed at a snippet the module could not read from disk: {error}"),
    )
}

pub fn record_or_defer_omission_with<F>(
    record: &mut F,
    draft: EvidenceUnitDraft,
    label: &str,
    deferred_omissions: &mut Vec<EvidenceUnitDraft>,
) where
    F: FnMut(EvidenceUnitDraft) -> Result<(), EvidenceRuntimeError>,
{
    if let Err(error) = record(draft.clone()) {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] ERROR gather.context could not record {label} omission before render: {error}; injecting it directly into the closed package"
        );
        deferred_omissions.push(draft);
    }
}

pub fn estimate_tokens(text: &str) -> usize {
    estimate_tokens_from_bytes(text.len())
}

pub fn markdown_section<'a>(package: &'a str, heading: &str) -> Option<&'a str> {
    let start = package.find(heading)?;
    let rest = &package[start..];
    let end = [
        rest[heading.len()..].find("\n## "),
        rest[heading.len()..].find("\n---\n"),
    ]
    .into_iter()
    .flatten()
    .min()
    .map(|offset| heading.len() + offset)
    .unwrap_or(rest.len());
    Some(&rest[..end])
}

pub fn estimate_tokens_from_bytes(bytes: usize) -> usize {
    bytes.div_ceil(4)
}

/// A MERGE delta-gather task in prose. The arbitrated `ResolvedRequest` carries
/// module bookkeeping (dedup key, member ids, ordinals, priorities) that a cheap
/// gatherer model cannot use; the task is the resolved target plus what the
/// requesting panel members said the evidence would decide.
pub fn delta_gather_prompt(request: &ResolvedRequest) -> String {
    let task = match &request.kind {
        ResolvedRequestKind::Read {
            path,
            start_line,
            end_line,
        } => format!("Read {path} lines {start_line}-{end_line} and record it as a snippet."),
        ResolvedRequestKind::Symbol {
            operation,
            symbol,
            path,
        } => format!(
            "Inspect the symbol {symbol} in {path} ({}) and record what it contains.",
            match operation {
                EvidenceRequestType::Zoom => "full body",
                EvidenceRequestType::Outline => "outline",
                EvidenceRequestType::FollowSymbol => "definition and usage",
                _ => "read",
            }
        ),
        ResolvedRequestKind::NeedsSearchResolution {
            symbol,
            candidate_paths,
            ..
        } => format!(
            "Locate the symbol {symbol} (candidate files: {}) and record its definition.",
            candidate_paths.join(", ")
        ),
        ResolvedRequestKind::Callgraph { op, symbol, depth } => {
            format!(
                "Run a callgraph {op} query on {symbol} (depth {depth}) and record the relations."
            )
        }
        ResolvedRequestKind::Git {
            fact,
            git_ref,
            path,
            ..
        } => match path {
            Some(path) => format!("Record the git fact {fact} for {path} at {git_ref}."),
            None => format!("Record the git fact {fact} at {git_ref}."),
        },
        ResolvedRequestKind::Search {
            lane,
            query,
            path_filter,
            offset,
        } => {
            format!("Run a {lane} search for: {query}. Path filter: {path_filter:?}; skip {offset} hits. Record what it turns up.")
        }
    };
    let mut prompt =
        format!("Gather only the evidence for this task and record every unit. {task}");
    let discriminants = request
        .contributions
        .iter()
        .filter_map(|contribution| contribution.expected_discriminant.as_deref())
        .collect::<BTreeSet<_>>();
    if !discriminants.is_empty() {
        prompt.push_str("\nThe panel needs this to decide: ");
        prompt.push_str(&discriminants.into_iter().collect::<Vec<_>>().join(" | "));
    }
    prompt
}

pub fn spec_gather_retryable_code(code: &str) -> bool {
    prefrontal_base::llm_runner_consumer::refusal_rule::daemon_route_refusal("", code)
        || prefrontal_base::llm_runner_consumer::refusal_rule::retryable_refusal_code(code)
        || prefrontal_base::worker_liveness::is_interrupted_run_code(code)
}

pub fn spec_gather_retryable_runner_error(
    error: &prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError,
) -> bool {
    prefrontal_base::llm_runner_consumer::runner_read_unavailable(error)
        || matches!(error, prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError::Module { code, .. } if spec_gather_retryable_code(code))
}

pub fn spec_gather_runner_error(
    error: &prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError,
) -> Value {
    use prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError;
    let mut facts = llm_runner_error_value(error);
    if let LlmRunnerConsumerError::Module {
        detail: Some(detail),
        ..
    } = error
    {
        facts["detail"] = detail.clone();
    }
    if matches!(error, LlmRunnerConsumerError::Unavailable(_)) {
        facts["code"] = json!("transient");
    }
    facts
}

pub fn spec_gather_retryable_failure(attempt: &LlmAttemptRecord) -> bool {
    spec_gather_retryable_refusal(attempt).is_some()
}

fn spec_gather_retryable_refusal(attempt: &LlmAttemptRecord) -> Option<String> {
    let error = serde_json::from_str::<Value>(attempt.error_json.as_deref()?).ok()?;
    // Confirmed interruptions use the cancel-grace allowance and then the
    // phase ladder, not the same-strike retry loop for runner availability.
    if error["code"]
        .as_str()
        .is_some_and(prefrontal_base::worker_liveness::is_interrupted_run_code)
    {
        return None;
    }
    // Prefer the provider's refusal to the wrapper recorded by harvest.
    let refusal = [&error["provider"], &error].into_iter().find_map(|value| {
        ["code", "broca_code", "provider_code"]
            .into_iter()
            .filter_map(|key| value[key].as_str())
            .find(|code| spec_gather_retryable_code(code))
            .or_else(|| {
                (value.get("method").is_none() && value["class"] == "transient")
                    .then(|| value["code"].as_str().unwrap_or("transient"))
            })
    });
    refusal.map(str::to_owned)
}

// Let brief runner outages clear without a model deadline, but stop copying the
// gather payload into fresh sessions after a few minutes of the same refusal.
const MAX_SAME_REFUSAL_GATHER_REPLACEMENTS: usize = 8;

fn spec_gather_retry_limit_reached(
    attempt: &LlmAttemptRecord,
    refusal: &str,
    previous: &[&LlmAttemptRecord],
) -> bool {
    let (base, ordinal) = replacement_attempt_identity(&attempt.attempt_id);
    // A replacement counts only if its immediate predecessor failed with the
    // same refusal. Successful replies and cancel-grace replays break the streak.
    previous
        .iter()
        .rev()
        .zip((0..ordinal).rev())
        .take(MAX_SAME_REFUSAL_GATHER_REPLACEMENTS)
        .take_while(|(predecessor, predecessor_ordinal)| {
            predecessor.state == LlmAttemptState::Failed
                && predecessor.phase_epoch == attempt.phase_epoch
                && replacement_attempt_identity(&predecessor.attempt_id)
                    == (base, *predecessor_ordinal)
                && spec_gather_retryable_refusal(predecessor).as_deref() == Some(refusal)
        })
        .count()
        == MAX_SAME_REFUSAL_GATHER_REPLACEMENTS
}

pub fn spec_gather_retry_delay(attempt: &LlmAttemptRecord) -> i64 {
    // The replacement ID counts retries across episodes.
    let (_, replacement) = replacement_attempt_identity(&attempt.attempt_id);
    1_000_i64 << replacement.min(6)
}

#[cfg(test)]
mod retry_tests {
    use super::*;

    #[test]
    fn spec_gather_retry_count_resets_after_success_or_different_refusal() {
        let failed = |ordinal| LlmAttemptRecord {
            attempt_id: if ordinal == 0 {
                "gather".into()
            } else {
                format!("gather-grace-replacement-{ordinal}")
            },
            consult_id: "consult".into(),
            phase: ConsultPhase::Gather,
            round: -1,
            subject_key: String::new(),
            attempt_n: 1,
            phase_epoch: 1,
            input_evidence_watermark: 0,
            send_payload_json: String::new(),
            payload_digest: String::new(),
            registry_context_json: None,
            usage_json: None,
            session_id: String::new(),
            send_id: String::new(),
            state: LlmAttemptState::Failed,
            next_action_at: 0,
            probe_attempts: 0,
            cancel_requested_at: None,
            cancel_grace_at: None,
            result_ref: None,
            rejected_text: None,
            error_json: Some(json!({"provider":{"code":"module_unavailable"}}).to_string()),
            late_recovery_status: None,
            created_at: 0,
            sent_at: None,
            settled_at: None,
        };
        let current = failed(8);
        let mut history: Vec<_> = (0..8).map(failed).collect();
        let exhausted = |history: &[LlmAttemptRecord]| {
            spec_gather_retry_limit_reached(
                &current,
                "module_unavailable",
                &history.iter().collect::<Vec<_>>(),
            )
        };
        assert!(exhausted(&history));

        // Even a successful reply that retained refusal diagnostics ends the streak.
        history[4].state = LlmAttemptState::Replied;
        assert!(!exhausted(&history));

        history[4].state = LlmAttemptState::Failed;
        history[4].error_json = Some(json!({"provider":{"code":"module_reloading"}}).to_string());
        assert!(!exhausted(&history));
    }
}

pub fn spec_starved_gather_attempts(
    consult: &ConsultRecord,
    draft: Option<&SpecDraftSnapshot>,
    gather_attempts: Option<&Vec<Value>>,
) -> Vec<Value> {
    use crate::consult::named_paths::NamedPathMode;

    let repo = consult.repository_root();
    let root = Path::new(&repo);
    let mut attempts = gather_attempts.cloned().unwrap_or_default();
    let mut named_paths = BTreeSet::new();
    for named in consult_named_paths(consult).unwrap_or_default() {
        let reason = match named.mode {
            NamedPathMode::NotInRepository => spec_starved_path_reason(consult, &repo, &named.path),
            NamedPathMode::NotAttached => "not_attached",
            NamedPathMode::SkippedBinary | NamedPathMode::SkippedSymlink => "filtered_out",
            _ => "no_evidence_recorded",
        };
        named_paths.insert(named.path.clone());
        attempts.push(json!({"path":named.path,"source":"intake","reason":reason,"mode":named.mode,"notes":named.notes}));
    }
    for include in parse_evidence_includes(consult)
        .unwrap_or_default()
        .into_iter()
        .filter(EvidenceIncludeRecord::is_text)
    {
        let path = evidence_include_display(&include);
        named_paths.insert(include.path);
        attempts.push(json!({"path":path,"source":"include","reason":"no_evidence_recorded"}));
    }
    let Some(bytes) = draft.map(|draft| draft.draft_bytes.as_slice()) else {
        return attempts;
    };
    let text = String::from_utf8_lossy(bytes);
    let tokens = evidence_prompt_tokens(&text);
    let mut seen_citations = BTreeSet::new();
    for (index, token) in tokens.iter().enumerate() {
        let path = evidence_prompt_path(token, root).or_else(|| {
            let spelling = strip_citation_suffix(token);
            let path = Path::new(spelling);
            (!path.is_absolute()
                && path.extension().is_some()
                && crate::consult::named_paths::non_path_reason(spelling).is_none()
                && (text.contains(&format!("`{token}`")) || root.join(path).is_file()))
            .then(|| spelling.to_owned())
        });
        let Some(path) = path.or_else(|| {
            absolute_evidence_path(token).map(|path| path.to_string_lossy().into_owned())
        }) else {
            continue;
        };
        if let Some([repository, at, revision]) = index
            .checked_sub(3)
            .and_then(|start| tokens.get(start..index))
        {
            if at == "at"
                && (7..=64).contains(&revision.len())
                && revision.bytes().all(|byte| byte.is_ascii_hexdigit())
            {
                let citation = format!("{repository} at {revision}: {token}");
                if seen_citations.insert(citation.clone()) {
                    attempts.push(json!({"path":path,"citation":citation,"repository":repository,"revision":revision,"source":"draft","reason":"sibling_citation_unresolved"}));
                }
                continue;
            }
        }
        if !named_paths.contains(&path) && seen_citations.insert(token.clone()) {
            attempts.push(json!({"path":path,"citation":token,"source":"draft","reason":spec_starved_path_reason(consult, &repo, &path)}));
        }
    }
    attempts
}

pub fn spec_starved_path_reason(consult: &ConsultRecord, repo: &str, path: &str) -> &'static str {
    let relative = Path::new(path);
    if relative.is_absolute()
        || relative
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return "outside_pinned_checkout";
    }
    let Some(head) = consult.evidence_head_sha.as_deref() else {
        return "evidence_pin_unavailable";
    };
    match prefrontal_base::worktree::repository_tree_path_exists(repo, head, path) {
        Ok(true) => "no_evidence_recorded",
        Err(_) => "pinned_lookup_failed",
        Ok(false) if path.starts_with(".cortexkit/internal-docs/") => "internal_doc_not_carried",
        Ok(false) if prefrontal_base::worktree::is_git_ignored(repo, path).unwrap_or(false) => {
            "ignored_not_carried"
        }
        Ok(false) if Path::new(repo).join(path).exists() => "not_in_pinned_tree",
        Ok(false) => "not_found",
    }
}

pub fn gather_consult_prompt(prompt_json: &str, panel_context: Option<&str>) -> String {
    gather_request_prompt(&consult_request_prose(prompt_json), panel_context)
}

fn gather_request_prompt(request: &str, panel_context: Option<&str>) -> String {
    caller_context_prompt(
        panel_context,
        format!(
            "Gather source-backed repository context for this request. Do not answer the request; explore, then reply with the single JSON object described in your instructions. Request: {request}"
        ),
    )
}

pub fn gather_consult_prompt_for(
    consult: &prefrontal_core::consult::types::ConsultRecord,
) -> String {
    append_gather_context(
        consult,
        gather_consult_prompt(&consult.prompt_json, consult.panel_context.as_deref()),
    )
}

fn append_gather_context(consult: &ConsultRecord, mut prompt: String) -> String {
    prompt.push_str(&mention_resolution_notes(consult));
    if let Ok(includes) = parse_evidence_includes(consult) {
        for include in includes.into_iter().filter(EvidenceIncludeRecord::is_text) {
            prompt.push_str(&included_evidence_line(&include));
            if let Some(selection) = include
                .selection
                .as_ref()
                .filter(|selection| selection.excerpt)
            {
                let ranges = selection
                    .ranges
                    .iter()
                    .map(|(start, end)| format!("{start}-{end}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                prompt.push_str(&format!("\nEVIDENCE EXCERPT: {}: excerpt: lines {} of {} lines; other lines not attached. Frozen text prefixes original line numbers; checkout line positions are not source line numbers.\n", include.path, if ranges.is_empty() { "none" } else { &ranges }, selection.total_lines));
            }
            if let Some(source) = include.foreign {
                prompt.push_str(&format!(
                    "\nFOREIGN READ-ONLY EVIDENCE: {} is frozen at {} in the gather checkout (repository {}, HEAD {}, freeze={}). Read only the frozen path, not the original checkout.\n",
                    source.original_path, include.path, source.repository, source.head_sha, source.freeze,
                ));
            }
        }
    }
    if consult.role == ConsultRole::PartitionChild {
        if let Ok(fence) = serde_json::from_str::<Vec<String>>(&consult.resolved_scope_json) {
            if !fence.is_empty() {
                prompt.push_str(
                    "\n\nPARTITION SCOPE: restrict exploration to these paths (and their imports):\n",
                );
                for path in fence {
                    prompt.push_str("- ");
                    prompt.push_str(&path);
                    prompt.push('\n');
                }
            }
        }
    }
    prompt
}

pub fn mention_resolution_notes(consult: &ConsultRecord) -> String {
    use crate::consult::named_paths::NamedPathMode;
    match consult_named_paths(consult) {
        Ok(named) => named
            .iter()
            .filter(|named| {
                matches!(
                    named.mode,
                    NamedPathMode::NotAttached
                        | NamedPathMode::AttachedForeign
                        | NamedPathMode::SkippedBinary
                        | NamedPathMode::SkippedSymlink
                ) || !named.notes.is_empty()
            })
            .map(|named| {
                format!(
                    "\nPROMPT PATH: {}: {} ({})\n",
                    named.path,
                    named.mode.token(),
                    named.notes.join("; ")
                )
            })
            .collect(),
        Err(error) => format!("\nEVIDENCE ERROR: {}\n", error.message),
    }
}

pub fn evidence_provenance(consult: &ConsultRecord) -> Option<EvidencePackageProvenance<'_>> {
    consult
        .evidence_head_sha
        .as_deref()
        .map(|evidence_head_sha| EvidencePackageProvenance {
            evidence_head_sha,
            mixed_snapshot: consult.evidence_mixed_snapshot.as_deref(),
            gather_failed: consult.gatherer_failed,
        })
}

pub(crate) fn spec_evidence_exclusions(consult: &ConsultRecord) -> Vec<String> {
    crate::spec::evidence_paths::DraftEvidencePaths::from_prompt(&consult.prompt_json)
        .map_or_else(Vec::new, |paths| paths.excluded_prefixes)
}

pub fn render_consult_evidence_package(
    consult: &ConsultRecord,
    units: &[EvidenceUnit],
    root: &Path,
) -> String {
    let mut package = match evidence_provenance(consult) {
        Some(provenance) => render_package_with_root_and_provenance(units, root, provenance),
        None => render_package_with_root(units, root),
    };
    package.push_str(&mention_resolution_notes(consult));
    crate::spec::evidence_paths::package_warnings(&consult.prompt_json, units, root) + &package
}

pub(crate) fn remaining_evidence_package_tokens(
    ceiling: usize,
    consult: &ConsultRecord,
    units: &[EvidenceUnit],
    root: &Path,
) -> usize {
    ceiling.saturating_sub(estimate_tokens(&render_consult_evidence_package(
        consult, units, root,
    )))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceDriftContext {
    pub line: String,
    pub instruction: Option<String>,
}

/// Panel members prepared together share the evidence and the commit it was
/// gathered from. The checkout root and successful citation counts can be reused,
/// but the ref under review can move and must be checked for each member.
#[derive(Default)]
pub(crate) struct SeatEvidenceDrift {
    root: Option<String>,
    changed_citations: HashMap<String, usize>,
}

impl SeatEvidenceDrift {
    pub(crate) fn context(
        &mut self,
        consult: &ConsultRecord,
        directory: &str,
        units: &[EvidenceUnit],
    ) -> Option<EvidenceDriftContext> {
        let pin = consult.evidence_head_sha.as_deref()?;
        let live_label = consult.evidence_ref.as_deref().unwrap_or("HEAD");
        let live_head =
            prefrontal_base::worktree::repository_ref_sha_at_root(directory, live_label).ok()?;
        if live_head == pin {
            return None;
        }
        let changed = if let Some(&cached) = self.changed_citations.get(&live_head) {
            cached
        } else {
            if self.root.is_none() {
                self.root = Some(prefrontal_base::worktree::repository_root(directory).ok()?);
            }
            let root = self.root.as_deref()?;
            match compare_evidence_paths(consult, root, pin, &live_head, units) {
                Some(count) => {
                    self.changed_citations.insert(live_head.clone(), count);
                    count
                }
                None => 0,
            }
        };
        Some(evidence_drift_notice(pin, live_label, &live_head, changed))
    }
}

pub fn short_evidence_sha(sha: &str) -> &str {
    sha.get(..12).unwrap_or(sha)
}

pub fn evidence_drift_context(
    consult: &ConsultRecord,
    units: &[EvidenceUnit],
) -> Option<EvidenceDriftContext> {
    evidence_drift_context_with(consult, || Some(units))
}

pub(crate) fn evidence_drift_context_with<Units: AsRef<[EvidenceUnit]>>(
    consult: &ConsultRecord,
    load_units: impl FnOnce() -> Option<Units>,
) -> Option<EvidenceDriftContext> {
    let evidence_head = consult.evidence_head_sha.as_deref()?;
    let repo_root = prefrontal_base::worktree::repository_root(&consult.repository_root()).ok()?;
    // Evidence pinned at a named ref (a spec campaign's integration ref) drifts
    // when that ref moves; the repository's HEAD may sit on another branch
    // entirely and says nothing about the code under review.
    let live_label = consult.evidence_ref.as_deref().unwrap_or("HEAD");
    let live_head =
        prefrontal_base::worktree::repository_ref_sha_at_root(&repo_root, live_label).ok()?;
    if live_head == evidence_head {
        return None;
    }
    let units = load_units()?;
    let changed = compare_evidence_paths(
        consult,
        &repo_root,
        evidence_head,
        &live_head,
        units.as_ref(),
    )
    .unwrap_or(0);
    Some(evidence_drift_notice(
        evidence_head,
        live_label,
        &live_head,
        changed,
    ))
}

fn compare_evidence_paths(
    consult: &ConsultRecord,
    repo_root: &str,
    evidence_head: &str,
    live_head: &str,
    units: &[EvidenceUnit],
) -> Option<usize> {
    let changed_paths = match prefrontal_base::worktree::changed_paths_between(
        repo_root,
        evidence_head,
        live_head,
    ) {
        Ok(paths) => paths,
        Err(error) => {
            eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: evidence drift path comparison failed for {}: {error}",
                    consult.consult_id
                );
            return None;
        }
    };
    Some(changed_paths.intersection(&cited_paths(units)).count())
}

fn evidence_drift_notice(
    evidence_head: &str,
    live_label: &str,
    live_head: &str,
    changed_citations: usize,
) -> EvidenceDriftContext {
    let evidence_head = short_evidence_sha(evidence_head);
    let live_head = short_evidence_sha(live_head);
    EvidenceDriftContext {
        line: format!(
            "evidence pinned at {evidence_head}; {live_label} now {live_head}; {changed_citations} of the files cited in evidence changed since"
        ),
        instruction: (changed_citations > 0).then(|| {
            format!(
                "findings that cite evidence for CHANGED files must say \"as of {evidence_head}\" rather than present tense."
            )
        }),
    }
}

pub fn append_evidence_drift_context(text: &mut String, drift: Option<&EvidenceDriftContext>) {
    let Some(drift) = drift else {
        return;
    };
    text.push_str("\n\nEVIDENCE DRIFT\n");
    text.push_str(&drift.line);
    if let Some(instruction) = &drift.instruction {
        text.push('\n');
        text.push_str(instruction);
    }
}

use crate::campaign::{CampaignPorts, CampaignService};

impl CampaignService {
    /// Stable tool ingress port. The private component selects the consult or
    /// active-gather mutation path without exposing either registry.
    pub fn gather_evidence_runtime_reject_canary_evidence_for_tool_call(
        &self,
        ports: &dyn CampaignPorts,
        session_id: &str,
        tool_call_key: Option<&str>,
    ) -> Result<u32, EvidenceRuntimeError> {
        self.gather_evidence.reject_canary_for_tool_call(
            &CampaignEvidenceCx {
                service: self,
                ports,
            },
            session_id,
            tool_call_key,
        )
    }

    /// Stable tool ingress port for an active in-memory gather.
    pub fn gather_evidence_runtime_record_evidence_for_session(
        &self,
        session_id: &str,
        draft: EvidenceUnitDraft,
    ) -> Result<EvidenceUnit, EvidenceRuntimeError> {
        self.gather_evidence.record_for_session(session_id, draft)
    }

    /// Stable tool ingress port. The component owns consult-vs-active routing and
    /// its named submission seams; this root method exposes no domain state.
    pub fn gather_evidence_runtime_record_evidence_for_tool_call(
        &self,
        ports: &dyn CampaignPorts,
        session_id: &str,
        tool_call_key: Option<&str>,
        draft: EvidenceUnitDraft,
    ) -> Result<String, EvidenceRuntimeError> {
        self.gather_evidence.record_for_tool_call(
            &CampaignEvidenceCx {
                service: self,
                ports,
            },
            session_id,
            tool_call_key,
            draft,
        )
    }

    pub async fn aft_tool_catalog(
        &self,
        caller_directory: &Path,
    ) -> Result<AftToolCatalog, ManagerOpError> {
        let modules = read_daemon_catalog_modules_for(
            &self.ctx.connection_file,
            &self.ctx.catalog_consumer,
            "",
            "read",
        )
        .await?;
        Ok(aft_tool_catalog_from_modules(&modules, caller_directory))
    }

    /// Refuse an unpinned evidence-bearing consult while the parent has uncommitted
    /// changes outside `.cortexkit/` and the explicitly included paths. Pinned refs
    /// read tracked files from immutable Git blobs, and includes are frozen at fire,
    /// so unrelated working-tree edits cannot change the package those consults read.
    pub fn require_clean_evidence_fire(
        &self,
        caller_directory: &str,
        included_paths: &[String],
        pinned_ref: bool,
    ) -> Result<(), ManagerOpError> {
        if pinned_ref {
            return Ok(());
        }
        match prefrontal_base::worktree::repository_dirty_status_except(caller_directory, included_paths) {
            Ok(None) => Ok(()),
            Ok(Some(_))
                if prefrontal_base::worktree::repository_has_no_commit(caller_directory) =>
            {
                Ok(())
            }
            Ok(Some(status)) => Err(ManagerOpError {
                code: "parent_dirty",
                message: format!(
                    "Cannot fire an evidence-bearing consult because the parent repository has uncommitted changes the panel would not see. Commit or stash them, add covered files to `evidence.include`, then retry.\nDirty entries:\n{status}"
                ),
            }),
            Err(prefrontal_base::worktree::WorktreeError::Git(error))
                if error.contains("not a git repository") =>
            {
                Ok(())
            }
            Err(error) => Err(ManagerOpError::invalid(format!(
                "cannot inspect repository before evidence-bearing consult fire: {error}"
            ))),
        }
    }

    pub async fn drive_campaign_gather(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let campaign =
            self.ensure_campaign_lease(ports.as_ref(), &snapshot.consult.consult_id, now_ms())?;
        let mint_only = snapshot.consult.kind == ConsultKind::Spec
            && spec_is_mint_only_refire(&snapshot.consult);
        if snapshot.consult.kind == ConsultKind::Spec {
            self.inherit_refire_owner_decision(ports.as_ref(), snapshot, mint_only)?;
        }
        if mint_only {
            let outcome =
                ports
                    .store()
                    .enter_spec_mint_only_merge(&EnterSpecMintOnlyMergeInput {
                        campaign_id: campaign.campaign_id.clone(),
                        expected_generation: campaign.lease_generation,
                        expected_phase_epoch: snapshot.consult.phase_epoch,
                        now: now_ms(),
                    })?;
            return Ok(matches!(outcome, MutationOutcome::Applied));
        }
        if snapshot.consult.gather_done_at.is_some() || snapshot.consult.gatherer_failed {
            let has_evidence = ports
                .store()
                .has_consult_evidence(&snapshot.consult.consult_id)
                .map_err(ManagerOpError::store)?;
            if !has_evidence && caller_named_specific_files(&snapshot.consult) {
                if snapshot.consult.kind == ConsultKind::Spec {
                    let reason = if snapshot.consult.gatherer_failed {
                        "spec_gather_failed"
                    } else {
                        "evidence_starved"
                    };
                    let outcome = self
                        .cancel_spec_and_publish_failure(
                            ports.as_ref(),
                            snapshot,
                            CampaignPhase::Gather,
                            reason,
                        )
                        .await?;
                    return Ok(matches!(outcome, MutationOutcome::Applied));
                }
                self.terminalize_consult(
                    ports.clone(),
                    snapshot,
                    ConsultPhase::Failed,
                    "evidence_starved",
                    None,
                )
                .await?;
                return Ok(false);
            }
            let watermark = snapshot.consult.next_unit_seq.saturating_sub(1);
            let _ = ports.store().mark_campaign_evidence_closed(
                &campaign.campaign_id,
                campaign.lease_generation,
                watermark,
                now_ms(),
            )?;
            self.ensure_spec_validation_marker(ports.as_ref(), snapshot, None)?;
            let outcome = ports
                .store()
                .park_spec_rounds_pending(&ParkSpecRoundsInput {
                    campaign_id: campaign.campaign_id.clone(),
                    expected_generation: campaign.lease_generation,
                    expected_phase_epoch: snapshot.consult.phase_epoch,
                    reason: SpecHoldingReason::RoundsDeferredToLaterSlice,
                    now: now_ms(),
                })?;
            return Ok(outcome == MutationOutcome::Applied);
        }
        let attempts = phase_attempts(snapshot, ConsultPhase::Gather);
        let Some((&attempt, previous)) = attempts.split_last() else {
            // Included files go to the panel whole, so they must fit the seats before
            // the gatherer is paid to add context around them; the files the prompt
            // only mentions are then placed within what is left.
            let ceiling = self
                .consult_package_ceiling(ports.as_ref(), snapshot)
                .await?;
            if self
                .refuse_named_files_over_ceiling(ports.clone(), snapshot, ceiling.clone())
                .await?
            {
                return Ok(false);
            }
            self.place_deferred_named_paths(ports.as_ref(), snapshot, ceiling.as_ref())
                .await?;
            self.prepare_gather_attempt(ports.clone(), snapshot).await?;
            return Ok(false);
        };
        match attempt.state {
            LlmAttemptState::Replied => Ok(true),
            LlmAttemptState::Failed | LlmAttemptState::Dead => {
                let refusal = if snapshot.consult.kind == ConsultKind::Spec {
                    spec_gather_retryable_refusal(attempt)
                } else {
                    None
                };
                if let Some(refusal) = refusal {
                    let now = now_ms();
                    if attempt.state == LlmAttemptState::Failed
                        && !spec_gather_retry_limit_reached(attempt, &refusal, previous)
                    {
                        let retry_at = attempt
                            .settled_at
                            .unwrap_or(attempt.created_at)
                            .saturating_add(spec_gather_retry_delay(attempt))
                            .max(now);
                        self.create_same_strike_replacement(
                            ports.as_ref(),
                            &snapshot.consult,
                            attempt,
                            "{}",
                            now,
                            Some(retry_at),
                        )?;
                        return Ok(false);
                    }
                    // An exhausted failure takes the same fallback as a dead attempt,
                    // without changing the recorded outcome of the failed run.
                    let _ = ports
                        .store()
                        .apply_attempt_fallback(&attempt.attempt_id, now)
                        .map_err(ManagerOpError::store)?;
                    return Ok(true);
                }
                if attempt.attempt_n < 3
                    && self
                        .create_rerouted_sidekick_successor(ports.as_ref(), snapshot, attempt)
                        .await?
                        .is_some()
                {
                    return Ok(false);
                }
                let _ = ports
                    .store()
                    .apply_attempt_fallback(&attempt.attempt_id, now_ms())
                    .map_err(|error| ManagerOpError::store(error))?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub async fn drive_consult_gather(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let executed = executed_plan(snapshot)?;
        if !executed.gather
            || snapshot.consult.gather_done_at.is_some()
            || snapshot.consult.gatherer_failed
        {
            return self.select_and_enter_fanout(ports.clone(), snapshot).await;
        }
        let attempts = phase_attempts(snapshot, ConsultPhase::Gather);
        let Some(attempt) = attempts.last().copied() else {
            // Included files go to the panel whole, so they must fit the seats before
            // the gatherer is paid to add context around them; the files the prompt
            // only mentions are then placed within what is left.
            let ceiling = self
                .consult_package_ceiling(ports.as_ref(), snapshot)
                .await?;
            if self
                .refuse_named_files_over_ceiling(ports.clone(), snapshot, ceiling.clone())
                .await?
            {
                return Ok(false);
            }
            self.place_deferred_named_paths(ports.as_ref(), snapshot, ceiling.as_ref())
                .await?;
            self.prepare_gather_attempt(ports.clone(), snapshot).await?;
            return Ok(false);
        };
        if attempt_budget_unmeetable(attempt) {
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                "package_budget_unmeetable",
                None,
            )
            .await?;
            return Ok(false);
        }
        match attempt.state {
            LlmAttemptState::Replied => Ok(true),
            LlmAttemptState::Failed | LlmAttemptState::Dead => {
                if attempt.attempt_n < 3
                    && self
                        .create_rerouted_sidekick_successor(ports.as_ref(), snapshot, attempt)
                        .await?
                        .is_some()
                {
                    return Ok(false);
                }
                let _ = ports
                    .store()
                    .apply_attempt_fallback(&attempt.attempt_id, now_ms())
                    .map_err(|error| ManagerOpError::store(error))?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub fn spec_gather_failure_facts(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        reason: &str,
    ) -> Option<Value> {
        if !matches!(reason, "evidence_starved" | "spec_gather_failed") {
            return None;
        }
        let mut facts = terminal_failure_result_json(snapshot, reason)["failure"].clone();
        if reason == "evidence_starved" {
            let draft = ports
                .store()
                .get_spec_draft_snapshot(&snapshot.consult.consult_id)
                .ok()
                .flatten();
            facts["attempts"] = json!(spec_starved_gather_attempts(
                &snapshot.consult,
                draft.as_ref(),
                facts["provider_error"]["gatherAttempts"].as_array(),
            ));
            if facts["attempts"].as_array().is_some_and(Vec::is_empty) {
                facts["attemptStatus"] = json!(if draft.is_some() {
                    "no_file_paths_named"
                } else {
                    "draft_snapshot_unavailable"
                });
            }
        }
        Some(facts)
    }

    pub fn pin_consult_evidence_head(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Result<Option<String>, ManagerOpError> {
        if let Some(head) = &consult.evidence_head_sha {
            return Ok(Some(head.clone()));
        }
        // Evidence is pinned in the consult's repository: the caller's directory,
        // or the project root a spec campaign's draft named.
        let repository = consult.repository_root();
        let root = Path::new(&repository);
        let candidate = match git_head_for_directory(root) {
            Ok(head) => head,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: evidence HEAD pin unavailable for {}: {}",
                    consult.consult_id, error.message
                );
                return Ok(None);
            }
        };
        ports
            .store()
            .pin_evidence_head_sha(&consult.consult_id, &candidate, now_ms())
            .map(Some)
            .map_err(ManagerOpError::store)
    }

    pub async fn evidence_read_root(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Result<PathBuf, ManagerOpError> {
        let live_root = PathBuf::from(consult.repository_root());
        let Some(evidence_head) = self.pin_consult_evidence_head(ports, consult)? else {
            return Ok(live_root);
        };

        let includes = parse_evidence_includes(consult)?;
        let evidence_owner = if !includes.is_empty() {
            consult
                .parent_consult_id
                .as_deref()
                .map(|parent_id| ports.store().get_consult(parent_id))
                .transpose()
                .map_err(ManagerOpError::store)?
                .flatten()
        } else {
            None
        };
        let owner = evidence_owner.as_ref().unwrap_or(consult);
        let root = self
            .materialize_evidence_checkout(ports, owner, &evidence_head, &includes)
            .await?;
        read_frozen_evidence_includes(&root, &includes)?;
        Ok(root)
    }

    /// Whether a newly created consult names include files whose frozen bytes are not
    /// yet stored as include evidence. athena.consult stores that evidence just after
    /// it commits the consult row, and the pinned checkout's include files are written
    /// from it. An `evidence_includes_json` that does not parse counts as not
    /// pending, so the checkout step runs and reports the parse error.
    pub fn fire_include_evidence_pending(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> bool {
        let Ok(includes) =
            serde_json::from_str::<Vec<EvidenceIncludeRecord>>(&consult.evidence_includes_json)
        else {
            return false;
        };
        let expected = includes.iter().filter(|record| record.is_frozen()).count();
        if expected == 0 {
            return false;
        }
        ports
            .store()
            .count_consult_include_evidence(&consult.consult_id)
            .is_ok_and(|count| count < expected as i64)
    }

    /// Materialize `owner`'s pinned evidence checkout and return its root.
    ///
    /// A fire no longer creates the checkout before replying, so the first call
    /// here usually creates it. A checkout created by this call holds only the
    /// pinned commit's tree, so the frozen include bytes the fire captured (files
    /// that may be untracked, ignored, or edited since the commit) are written into
    /// it from the owner's durable include evidence. Git can register the checkout
    /// before the overlay is done. Replay an unmarked overlay, but leave a completed
    /// overlay untouched so the caller still detects drift when verifying its bytes.
    pub async fn materialize_evidence_checkout(
        &self,
        ports: &dyn CampaignPorts,
        owner: &ConsultRecord,
        evidence_head: &str,
        includes: &[EvidenceIncludeRecord],
    ) -> Result<PathBuf, ManagerOpError> {
        let store = ports.store().clone();
        let config = self
            .ctx
            .worktrees
            .lock()
            .expect("worktrees config poisoned")
            .clone();
        let consult_id = owner.consult_id.clone();
        let repository = owner.repository_root();
        let materialize_head = evidence_head.to_string();
        let includes = includes.to_vec();
        let materialized = tokio::task::spawn_blocking(move || {
            let overlay = |worktree: prefrontal_base::worktree::EvidenceWorktree| {
                let root = PathBuf::from(&worktree.path);
                if !includes.is_empty() {
                    let marker = worktree.include_overlay_marker_path()?;
                    match marker.symlink_metadata() {
                        Ok(meta) if meta.is_file() => return Ok(root),
                        Ok(_) => return Err("invalid evidence overlay completion marker".into()),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error.to_string()),
                    }
                    let units = store
                        .list_consult_include_evidence(&consult_id)
                        .map_err(|error| error.to_string())?;
                    let mut attachments = std::collections::HashMap::new();
                    for record in &units {
                        if let Ok(unit) = evidence_record_to_unit(record) {
                            let path = match &unit.payload {
                                EvidencePayload::Include(include) => &include.path,
                                EvidencePayload::ImageInclude(include) => &include.path,
                                _ => continue,
                            };
                            attachments.insert(path.clone(), unit.payload);
                        }
                    }
                    for include in includes.iter().filter(|record| record.is_frozen()) {
                        let path = &include.path;
                        let Some(bytes) = attachments
                            .get(path)
                            .and_then(|payload| {
                                crate::consult::evidence_images::attachment_bytes(include, payload)
                            })
                            .transpose()?
                        else {
                            continue;
                        };
                        let mut destination = root.clone();
                        for component in Path::new(path).components() {
                            let std::path::Component::Normal(name) = component else {
                                return Err(format!("invalid evidence overlay path: {path}"));
                            };
                            destination.push(name);
                            match destination.symlink_metadata() {
                                Ok(meta) if meta.file_type().is_symlink() => {
                                    return Err(format!(
                                        "evidence overlay crosses symlink: {path}"
                                    ));
                                }
                                Ok(_) => {}
                                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                                Err(error) => return Err(error.to_string()),
                            }
                        }
                        if let Some(parent) = destination.parent() {
                            std::fs::create_dir_all(parent).map_err(|error| {
                                format!(
                                    "cannot create evidence include directory for {path}: {error}"
                                )
                            })?;
                        }
                        if path.starts_with(".athena-evidence/") {
                            let parent = destination
                                .parent()
                                .unwrap()
                                .canonicalize()
                                .map_err(|e| e.to_string())?;
                            if !parent.starts_with(root.canonicalize().map_err(|e| e.to_string())?)
                                || destination
                                    .symlink_metadata()
                                    .is_ok_and(|m| m.file_type().is_symlink())
                            {
                                return Err(format!(
                                    "foreign evidence overlay escapes isolated checkout: {path}"
                                ));
                            }
                        }
                        prefrontal_base::tracked_io::write(
                            prefrontal_core::write_ledger::Domain::EvidenceFreeze,
                            &consult_id,
                            &destination,
                            &bytes,
                        )
                        .map_err(|error| {
                            format!("cannot freeze evidence include {path}: {error}")
                        })?;
                    }
                    read_frozen_evidence_includes(&root, &includes)
                        .map_err(|error| error.message)?;
                    std::fs::File::create_new(marker).map_err(|error| {
                        format!("cannot mark evidence overlay complete: {error}")
                    })?;
                }
                Ok::<PathBuf, String>(root)
            };
            prefrontal_base::worktree::with_materialized_evidence_worktree(
                &config,
                &consult_id,
                &repository,
                &materialize_head,
                overlay,
            )
            .map_err(|error| error.to_string())?
        })
        .await
        .map_err(|error| {
            ManagerOpError::executor(format!("evidence worktree task failed: {error}"))
        })?;
        materialized.map_err(|error| {
            ManagerOpError::executor(format!(
                "pinned evidence checkout at {} could not be materialized: {error}",
                short_evidence_sha(evidence_head)
            ))
        })
    }

    pub fn tracked_follow_up_owner(consult: &ConsultRecord) -> ConsultRecord {
        let mut owner = consult.clone();
        // A source cache is not a consult row; keep it out of the evidence-ct-*
        // namespace that the disk janitor resolves back to stored consults.
        owner.consult_id = format!("source-{}", consult.consult_id);
        owner
    }

    pub async fn tracked_follow_up_root(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Result<PathBuf, ManagerOpError> {
        let head = consult
            .evidence_head_sha
            .as_deref()
            .ok_or_else(|| ManagerOpError::corrupt("tracked follow-up has no evidence head"))?;
        // Keep AFT's source tree separate: the panel checkout may contain excerpt
        // overlays, whose formatted lines are not the tracked file's source lines.
        self.materialize_evidence_checkout(
            ports,
            &Self::tracked_follow_up_owner(consult),
            head,
            &[],
        )
        .await
    }

    pub async fn reclaim_consult_evidence_worktree(&self, consult: &ConsultRecord) {
        // The source checkout holds no attachment bytes, so nothing in it is
        // needed when the consult is started again from the same evidence.
        self.reclaim_evidence_checkout(&Self::tracked_follow_up_owner(consult))
            .await;
        // Included files can be untracked or ignored, so the evidence checkout is their only
        // durable byte source for later refires. Keep that checkout while its manifest is nonempty.
        if serde_json::from_str::<Vec<EvidenceIncludeRecord>>(&consult.evidence_includes_json)
            .is_ok_and(|includes| !includes.is_empty())
        {
            return;
        }
        self.reclaim_evidence_checkout(consult).await;
    }

    pub async fn reclaim_evidence_checkout(&self, consult: &ConsultRecord) {
        let Some(evidence_head) = consult.evidence_head_sha.clone() else {
            return;
        };
        let config = self
            .ctx
            .worktrees
            .lock()
            .expect("worktrees config poisoned")
            .clone();
        let Ok(path) = prefrontal_base::worktree::evidence_worktree_path(
            &config,
            &consult.consult_id,
            &consult.repository_root(),
            &evidence_head,
        ) else {
            return;
        };
        if !Path::new(&path).exists() {
            return;
        }
        let consult_id = consult.consult_id.clone();
        let repository = consult.repository_root();
        let result = tokio::task::spawn_blocking(move || {
            prefrontal_base::worktree::reclaim_evidence_worktree(
                &config,
                &consult_id,
                &repository,
                &evidence_head,
            )
        })
        .await;
        match result {
            Ok(result) if result.removed => {}
            Ok(result) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: evidence worktree reclaim failed for {}: {}",
                consult.consult_id,
                result
                    .error
                    .as_deref()
                    .unwrap_or("worktree remained present")
            ),
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: evidence worktree reclaim task failed for {}: {error}",
                consult.consult_id
            ),
        }
    }

    pub fn initial_gather_prompt(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> Result<String, ManagerOpError> {
        use crate::spec::runtime::{draft_reference_from_prompt, refired_from_from_prompt};

        if consult.kind != ConsultKind::Spec {
            return Ok(gather_consult_prompt_for(consult));
        }

        // A draft may be outside the pinned checkout or absent at its commit.
        // Give the gatherer the frozen bytes without widening its read scope.
        let reference = draft_reference_from_prompt(&consult.prompt_json)
            .ok_or_else(|| ManagerOpError::corrupt("spec campaign has no draft reference"))?;
        let draft = self.validated_spec_draft_snapshot(
            ports,
            &consult.consult_id,
            &consult.caller_directory,
            &reference,
            None,
            refired_from_from_prompt(&consult.prompt_json).is_some(),
        )?;
        let text = std::str::from_utf8(&draft.bytes)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        // The specification steers which files the gatherer reads; it is not a
        // source the gatherer may cite.
        let request = format!("The request is the specification below, frozen when the campaign started and given inline. Gather repository evidence for it. The specification itself is not evidence: don't cite it, and don't look for it as a file, because it may not be in the checkout you can read.\n\nSPECIFICATION\n{text}");
        let mut prompt = append_gather_context(
            consult,
            gather_request_prompt(&request, consult.panel_context.as_deref()),
        );
        use crate::spec::evidence_paths::{DraftEvidencePaths, DRAFT_EVIDENCE_PATHS_KEY};
        if let Some(paths) = DraftEvidencePaths::from_prompt(&consult.prompt_json) {
            // The paths come as data so the seat can match them exactly.
            prompt.push_str(&format!(
                "\n\nThe JSON line below lists the paths the specification names. Gather from namedFiles and namedFolders first. missingPaths don't exist yet. Never cite anything under excludedPrefixes.\n{}",
                json!({ (DRAFT_EVIDENCE_PATHS_KEY): paths })
            ));
        }
        Ok(prompt)
    }

    pub async fn prepare_gather_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        let available_models: Vec<String> =
            serde_json::from_str(&snapshot.consult.available_models_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let exclude_route_keys: Vec<String> =
            serde_json::from_str(&snapshot.consult.exclude_route_keys_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let subscription_keys: Vec<String> =
            serde_json::from_str(&snapshot.consult.subscription_keys_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let selection = match self
            .ctx
            .route_cooldown_recorder
            .select_route(RouteSelectInput {
                project_root: Some(snapshot.consult.caller_directory.clone()),
                tier_consumer: None,
                service_tier: None,
                target_agent: "explore".to_string(),
                consumer: Some(prefrontal_core::module_name!(".athena.gather").to_string()),
                executor: Some(WorkerSubstrate::Broca),
                workload: Some("sidekick.gather".to_string()),
                completion: Some(CompletionKind::SubmitTool),
                pin: None,
                pin_origin: None,
                pin_fallback: None,
                requirements: json!({ "iq": 30, "eq": 0 }),
                available_models,
                substrate: Some(WorkerSubstrate::Broca),
                exclude_route_keys,
                required_capabilities: None,
                subscription_keys,
                prefer_prompt_cache: true,
                task_id: Some(snapshot.consult.consult_id.clone()),
                task_ref: None,
                parent_session_id: snapshot.consult.caller_session.clone(),
                send_id: None,
                concurrency_slots: None,
            })
            .await
        {
            Ok(selection) => selection,
            Err(error) => {
                return Err(crate::consult::runtime::first_phase_selection_error(
                    ports.as_ref(),
                    &snapshot.consult.consult_id,
                    ConsultPhase::Gather,
                    error,
                )
                .await)
            }
        };
        let selected = selection.selected;
        let root = self
            .evidence_read_root(ports.as_ref(), &snapshot.consult)
            .await?;
        let catalog = self.aft_tool_catalog(&root).await?;
        if catalog.tools.is_empty() {
            return Err(ManagerOpError::executor(
                "AFT read-tool catalog is unavailable",
            ));
        }
        let max_package_tokens = self
            .consult_package_ceiling(ports.as_ref(), snapshot)
            .await?
            .map(|ceiling| ceiling.tokens);
        // The package already holds the included files and whatever the mentioned
        // files were placed as; the gatherer gets what they leave.
        let evidence_units = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(ManagerOpError::store)?
            .iter()
            .filter_map(|record| evidence_record_to_unit(record).ok())
            .collect::<Vec<_>>();
        let named_path_tokens = evidence_units
            .iter()
            .filter(|unit| {
                unit.source.tool == crate::consult::named_paths::NAMED_PATH_SOURCE_TOOL
                    || (unit.source.tool == "zoom" && unit.kind() == "signature")
                    || matches!(unit.source.tool.as_str(), "git_grep" | "git_show")
            })
            .map(|unit| match &unit.payload {
                EvidencePayload::Include(include) => include.text.len(),
                EvidencePayload::Signature(signature) => signature.text.len(),
                EvidencePayload::Omission(omission) => omission.detail.len(),
                EvidencePayload::Snippet(snippet) => snippet.text.len(),
                EvidencePayload::SearchTrace(trace) => trace.lane_status.len(),
                _ => 0,
            })
            .fold(0usize, |total, bytes| {
                total.saturating_add(bytes.div_ceil(3))
            });
        let remaining_package_tokens = max_package_tokens
            .map(|budget| {
                recorded_include_token_estimate(&snapshot.consult).map(|reserved| {
                    budget
                        .saturating_sub(reserved)
                        .saturating_sub(comparison_unit_tokens(&evidence_units))
                        .saturating_sub(named_path_tokens)
                })
            })
            .transpose()?;
        let context = ConsultGatherRegistryContext {
            git_head: git_head_for_directory(&root).ok(),
            gather_root: Some(root),
            allowed_source_tools: Some(gather_allowed_source_tools(&catalog.tools)),
            max_package_tokens: remaining_package_tokens,
            frozen_excerpts: frozen_excerpt_manifest(&snapshot.consult)?,
            excluded_prefixes: spec_evidence_exclusions(&snapshot.consult),
        };
        let registry_context_json = route_metadata_json(
            Some(consult_gather_context_json(&context, max_package_tokens)?),
            &selected.route_key,
            (!selected.capacity_key.is_empty()).then_some(selected.capacity_key.as_str()),
            Some(selection.decision_id.as_str()),
            selection.decision_surface,
            selected.prompt_params["project_id"].as_str(),
        );
        let mut prompt = self.initial_gather_prompt(ports.as_ref(), &snapshot.consult)?;
        prompt.push_str(&named_path_gather_pointers(&named_path_placements(
            &snapshot.consult,
            &evidence_units,
        )));
        let (gather_system, prompt) = if snapshot.consult.kind == ConsultKind::Spec {
            let (material, dynamic_message) = crate::spec::gather::spec_gather_role_leg(
                ports.store().as_ref(),
                &snapshot.consult.consult_id,
                prompt,
                &ports.require_live_tool_catalog("broca")?,
            )
            .map_err(|wire_err| ManagerOpError {
                code: wire_err.code,
                message: wire_err.message,
            })?;
            (
                crate::spec::gather::spec_gather_system_prompt(&material, max_package_tokens),
                dynamic_message.as_str().to_string(),
            )
        } else {
            (gather_system_prompt_for(max_package_tokens), prompt)
        };
        self.prepare_consult_attempt(
            ports.clone(),
            &snapshot.consult,
            ConsultPhase::Gather,
            -1,
            "",
            1,
            &selected.route_key,
            selected.prompt_params,
            prompt,
            Some(gather_system),
            Value::Array(catalog.tools),
            None,
            registry_context_json,
        )
    }

    pub async fn prepare_merge_gather_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
        request: &ResolvedRequest,
    ) -> Result<LlmAttemptRecord, ManagerOpError> {
        let available_models: Vec<String> =
            serde_json::from_str(&snapshot.consult.available_models_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let selection = self
            .ctx
            .route_cooldown_recorder
            .select_route(RouteSelectInput {
                project_root: Some(snapshot.consult.caller_directory.clone()),
                tier_consumer: None,
                service_tier: None,
                target_agent: "explore".to_string(),
                consumer: Some(prefrontal_core::module_name!(".athena.gather").to_string()),
                executor: Some(WorkerSubstrate::Broca),
                workload: Some("sidekick.gather".to_string()),
                completion: Some(CompletionKind::SubmitTool),
                pin: None,
                pin_origin: None,
                pin_fallback: None,
                requirements: json!({ "iq": 30, "eq": 0 }),
                available_models,
                substrate: Some(WorkerSubstrate::Broca),
                exclude_route_keys: serde_json::from_str(&snapshot.consult.exclude_route_keys_json)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                required_capabilities: None,
                subscription_keys: serde_json::from_str(&snapshot.consult.subscription_keys_json)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                prefer_prompt_cache: true,
                task_id: Some(snapshot.consult.consult_id.clone()),
                task_ref: None,
                parent_session_id: snapshot.consult.caller_session.clone(),
                send_id: None,
                concurrency_slots: None,
            })
            .await
            .map_err(crate::consult::runtime::fresh_selection_error)?;
        let selected = selection.selected;
        let root = self
            .evidence_read_root(ports.as_ref(), &snapshot.consult)
            .await?;
        // Only execution paths move to the frozen checkout; the original request
        // key remains the durable identity used to match merge attempts.
        let execution_request = ResolvedRequest {
            kind: rebase_deterministic_request_kind(
                &request.kind,
                Path::new(&snapshot.consult.repository_root()),
                &root,
            )
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?,
            ..request.clone()
        };
        let catalog = self.aft_tool_catalog(&root).await?;
        if catalog.tools.is_empty() {
            return Err(ManagerOpError::executor(
                "AFT read-tool catalog is unavailable",
            ));
        }
        let max_package_tokens = self
            .frozen_panel_package_ceiling(ports.as_ref(), snapshot)?
            .map(|ceiling| ceiling.tokens);
        let evidence = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(ManagerOpError::store)?
            .iter()
            .map(evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()
            .map_err(ManagerOpError::corrupt)?;
        let drift = evidence_drift_context(&snapshot.consult, &evidence);
        let context = ConsultGatherRegistryContext {
            git_head: git_head_for_directory(&root).ok(),
            max_package_tokens: max_package_tokens.map(|ceiling| {
                remaining_evidence_package_tokens(ceiling, &snapshot.consult, &evidence, &root)
            }),
            gather_root: Some(root),
            allowed_source_tools: Some(gather_allowed_source_tools(&catalog.tools)),
            frozen_excerpts: frozen_excerpt_manifest(&snapshot.consult)?,
            excluded_prefixes: spec_evidence_exclusions(&snapshot.consult),
        };
        let mut prompt = caller_context_prompt(
            snapshot.consult.panel_context.as_deref(),
            delta_gather_prompt(&execution_request),
        );
        append_evidence_drift_context(&mut prompt, drift.as_ref());
        let (gather_system, prompt) = if snapshot.consult.kind == ConsultKind::Spec {
            let (material, dynamic_message) = crate::spec::gather::spec_gather_role_leg(
                ports.store().as_ref(),
                &snapshot.consult.consult_id,
                prompt,
                &ports.require_live_tool_catalog("broca")?,
            )
            .map_err(|wire_err| ManagerOpError {
                code: wire_err.code,
                message: wire_err.message,
            })?;
            (
                crate::spec::gather::spec_gather_system_prompt(&material, max_package_tokens),
                dynamic_message.as_str().to_string(),
            )
        } else {
            (gather_system_prompt_for(max_package_tokens), prompt)
        };
        // The delta gather owns this selection, not its predecessor's decision.
        let registry_context_json = route_metadata_json(
            Some(consult_gather_context_json(&context, max_package_tokens)?),
            &selected.route_key,
            (!selected.capacity_key.is_empty()).then_some(selected.capacity_key.as_str()),
            Some(selection.decision_id.as_str()),
            selection.decision_surface,
            selected.prompt_params["project_id"].as_str(),
        );
        self.prepare_consult_attempt(
            ports.clone(),
            &snapshot.consult,
            ConsultPhase::Merge,
            snapshot.consult.round,
            &request.key,
            1,
            &selected.route_key,
            selected.prompt_params,
            prompt,
            Some(gather_system),
            Value::Array(catalog.tools),
            None,
            registry_context_json,
        )
    }
}

use crate::consult::runtime::absolute_evidence_path;
use crate::consult::runtime::caller_context_prompt;
use crate::consult::runtime::comparison_unit_tokens;
use crate::consult::runtime::consult_named_paths;
use crate::consult::runtime::consult_request_prose;
use crate::consult::runtime::evidence_include_display;
use crate::consult::runtime::evidence_prompt_path;
use crate::consult::runtime::evidence_prompt_tokens;
use crate::consult::runtime::executed_plan;
use crate::consult::runtime::included_evidence_line;
use crate::consult::runtime::named_path_gather_pointers;
use crate::consult::runtime::named_path_placements;
use crate::consult::runtime::parse_evidence_includes;
use crate::consult::runtime::read_frozen_evidence_includes;
use crate::consult::runtime::recorded_include_token_estimate;
use crate::consult::runtime::replacement_attempt_identity;
use crate::consult::runtime::strip_citation_suffix;
use crate::consult::service_items::EvidenceSelection;
use crate::gather_evidence::final_output::GatherFinalOmission;
use crate::gather_evidence::final_output::GatherFinalOutput;
use crate::gather_evidence::final_output::GatherFinalSnippet;
use crate::gather_evidence::snippet::read_signature_ranges;
use crate::gather_evidence::snippet::read_snippet_from_root;
use crate::gather_evidence::snippet::read_snippet_from_root_with_metadata;
use crate::gather_evidence::snippet::snippet_token_ceiling;
use crate::gather_evidence::snippet::split_resolved_pointed_snippet;
use crate::gather_evidence::snippet::stamp_resolved_snippet;
use crate::gather_evidence::snippet::verify_snippet_total_lines;
use crate::gather_evidence::snippet::SnippetRoot;
use crate::gather_evidence::snippet::{find_frozen_excerpt, read_frozen_excerpt_snippet};
use crate::gather_evidence::validation::final_omission_draft;
use crate::gather_evidence::validation::validate_evidence_draft_with_context;
use crate::gather_evidence::validation::EvidenceRuntimeError;
use crate::gather_evidence::ConsultGatherRegistryContext;
use crate::gather_prompt::gather_system_prompt_for;
use crate::spec::runtime::attempt_budget_unmeetable;
use crate::spec::runtime::caller_named_specific_files;
use crate::spec::runtime::phase_attempts;
use crate::spec::runtime::spec_is_mint_only_refire;
use crate::spec::runtime::terminal_failure_result_json;
use prefrontal_base::aft_direct::AftDirectError;
use prefrontal_base::catalog_follower::read_daemon_catalog_modules_for;
use prefrontal_base::clock::now_ms;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::routing_cooldown::CompletionKind;
use prefrontal_base::routing_cooldown::PanelMember;
use prefrontal_base::routing_cooldown::RouteSelectInput;
use prefrontal_core::campaign::types::CampaignPhase;
use prefrontal_core::campaign::types::EnterSpecMintOnlyMergeInput;
use prefrontal_core::campaign::types::MutationOutcome;
use prefrontal_core::campaign::types::ParkSpecRoundsInput;
use prefrontal_core::campaign::types::SpecHoldingReason;
use prefrontal_core::consult::evidence_record_to_unit;
use prefrontal_core::consult::evidence_source_fingerprint;
use prefrontal_core::consult::rebase_request_path_for_gather;
use prefrontal_core::consult::types::ConsultKind;
use prefrontal_core::consult::types::ConsultPhase;
use prefrontal_core::consult::types::ConsultRecord;
use prefrontal_core::consult::types::ConsultRole;
use prefrontal_core::consult::types::ConsultSnapshot;
use prefrontal_core::consult::types::EvidenceRequestType;
use prefrontal_core::consult::types::LlmAttemptRecord;
use prefrontal_core::consult::types::LlmAttemptState;
use prefrontal_core::consult::types::ResolvedRequest;
use prefrontal_core::consult::types::ResolvedRequestKind;
use prefrontal_core::consult::types::SpecDraftSnapshot;
use prefrontal_core::evidence::render::cited_paths;
use prefrontal_core::evidence::render::render_package_with_root;
use prefrontal_core::evidence::render::render_package_with_root_and_provenance;
use prefrontal_core::evidence::render::EvidencePackageProvenance;
use prefrontal_core::evidence::types::EvidencePayload;
use prefrontal_core::evidence::types::EvidenceSource;
use prefrontal_core::evidence::types::EvidenceUnit;
use prefrontal_core::evidence::types::EvidenceUnitDraft;
use prefrontal_core::evidence::types::GitFactEvidence;
use prefrontal_core::evidence::types::GitFactKind;
use prefrontal_core::evidence::types::InterpretationEvidence;
use prefrontal_core::evidence::types::OmissionEvidence;
use prefrontal_core::evidence::types::OmissionWhy;
use prefrontal_core::evidence::types::RelationEdge;
use prefrontal_core::evidence::types::RelationEndpoint;
use prefrontal_core::evidence::types::RelationEvidence;
use prefrontal_core::evidence::types::SignatureEvidence;
use prefrontal_core::evidence::types::SnippetEvidence;
use prefrontal_core::evidence::types::REPLY_SNIPPET_ID_KEY;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_process::Command;
use serde_json::json;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::consult::store::ConsultStore;

use crate::consult::service_items::EvidenceIncludeRecord;

use crate::campaign::CampaignEvidenceCx;

use prefrontal_base::llm_runner_consumer::service_items::{
    llm_runner_error_value, route_metadata_json,
};

impl CampaignService {
    /// Stable tool ingress port. The private component selects the consult or
    /// active-gather mutation path without exposing either registry.
    pub fn reject_canary_evidence_for_tool_call(
        &self,
        ports: &dyn CampaignPorts,
        session_id: &str,
        tool_call_key: Option<&str>,
    ) -> Result<u32, EvidenceRuntimeError> {
        self.gather_evidence_runtime_reject_canary_evidence_for_tool_call(
            ports,
            session_id,
            tool_call_key,
        )
    }

    /// Stable tool ingress port for an active in-memory gather.
    pub fn record_evidence_for_session(
        &self,
        session_id: &str,
        draft: EvidenceUnitDraft,
    ) -> Result<EvidenceUnit, EvidenceRuntimeError> {
        self.gather_evidence_runtime_record_evidence_for_session(session_id, draft)
    }

    /// Stable tool ingress port. The component owns consult-vs-active routing and
    /// its named submission seams; this root method exposes no domain state.
    pub fn record_evidence_for_tool_call(
        &self,
        ports: &dyn CampaignPorts,
        session_id: &str,
        tool_call_key: Option<&str>,
        draft: EvidenceUnitDraft,
    ) -> Result<String, EvidenceRuntimeError> {
        self.gather_evidence_runtime_record_evidence_for_tool_call(
            ports,
            session_id,
            tool_call_key,
            draft,
        )
    }
}
