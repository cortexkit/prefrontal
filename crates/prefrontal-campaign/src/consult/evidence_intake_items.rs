use super::evidence_images::{ImageBudget, IMAGE_BUDGET_EXHAUSTED, IMAGE_TOO_LARGE};
use super::runtime::foreign_evidence_git;
use super::runtime::size_refusal_listing;
use super::runtime::{
    freeze_repository_evidence_from_source, freeze_repository_evidence_with_images,
};
use crate::consult::service_items::EvidenceIncludeRecord;
use crate::consult::service_items::EvidenceSelection;
use crate::consult::service_items::ForeignEvidenceSource;
use crate::consult::service_items::FrozenEvidenceInclude;
use crate::consult::service_items::NamedPathCandidate;
use crate::gather_evidence::runtime::seated_panel_package_ceiling;
use prefrontal_base::aft_direct::AftDirectError;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_core::consult::types::ConsultRecord;
use prefrontal_core::consult::types::ResolvedRequestKind;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

pub fn parse_evidence_includes(
    consult: &ConsultRecord,
) -> Result<Vec<EvidenceIncludeRecord>, ManagerOpError> {
    let records: Vec<Value> =
        serde_json::from_str(&consult.evidence_includes_json).map_err(|error| {
            ManagerOpError::corrupt(format!(
                "consult {} evidence include manifest: {error}",
                consult.consult_id
            ))
        })?;
    records
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            let name = value
                .get("path")
                .and_then(Value::as_str)
                .unwrap_or("<unnamed>")
                .to_string();
            let record: EvidenceIncludeRecord = serde_json::from_value(value).map_err(|error| {
                ManagerOpError::corrupt(format!(
                    "consult {} evidence include record {index} ({name}): {error}",
                    consult.consult_id
                ))
            })?;
            let valid_file_identity = record.file_sha256.as_ref().is_none_or(|sha256| {
                sha256.len() == 64 && sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
            }) && record.file_sha256.is_some()
                == record.file_bytes.is_some();
            let valid_digest = if record.skip_reason.is_some() {
                record.sha256.is_empty() && record.bytes == 0 && !record.image
            } else {
                record.sha256.len() == 64
                    && record.sha256.bytes().all(|byte| byte.is_ascii_hexdigit())
            };
            if record.path.is_empty() || !valid_digest || !valid_file_identity {
                return Err(ManagerOpError::corrupt(format!(
                    "consult {} evidence include record {index} ({name}): invalid path or sha256",
                    consult.consult_id
                )));
            }
            if Path::new(&record.path).is_absolute()
                || Path::new(&record.path)
                    .components()
                    .any(|part| matches!(part, std::path::Component::ParentDir))
                || record.foreign.as_ref().is_some_and(|source| {
                    !Path::new(&source.repository).is_absolute()
                        || !Path::new(&source.original_path).is_absolute()
                        || !Path::new(&source.original_path).starts_with(&source.repository)
                })
            {
                return Err(ManagerOpError::corrupt(format!(
                    "consult {} evidence include record {index} ({name}): invalid origin path",
                    consult.consult_id
                )));
            }
            Ok(record)
        })
        .collect()
}

pub fn follow_up_path(kind: &ResolvedRequestKind) -> Option<&str> {
    match kind {
        ResolvedRequestKind::Read { path, .. } | ResolvedRequestKind::Symbol { path, .. } => {
            Some(path)
        }
        _ => None,
    }
}

pub fn included_evidence_line(include: &EvidenceIncludeRecord) -> String {
    let original = include
        .foreign
        .as_ref()
        .map(|source| source.original_path.as_str())
        .unwrap_or(&include.path);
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
        let file_sha256 = include.file_sha256.as_deref().unwrap_or(&include.sha256);
        let file_bytes = include.file_bytes.unwrap_or(include.bytes);
        format!("\nINCLUDED EVIDENCE: {original} is attached at {} as an excerpt of lines {ranges}; its full frozen file identity is sha256 {file_sha256}, {file_bytes} bytes (excerpt sha256 {}, {} bytes). Its frozen bytes are available independently of whether the pinned Git tree tracks it.\n", include.path, include.sha256, include.bytes)
    } else {
        format!("\nINCLUDED EVIDENCE: {original} is attached at {} (sha256 {}). Its frozen bytes are available independently of whether the pinned Git tree tracks it.\n", include.path, include.sha256)
    }
}

/// An attachment approves its source directory, not other paths in the live
/// repository. AFT, rather than core, resolves symbols and imports within it.
pub fn include_follow_up_origin(
    consult: &ConsultRecord,
    includes: &[EvidenceIncludeRecord],
    kind: &ResolvedRequestKind,
) -> Result<Option<(PathBuf, ResolvedRequestKind)>, ManagerOpError> {
    let Some(path) = follow_up_path(kind) else {
        return Ok(None);
    };
    let repository = prefrontal_core::stored_path::resolve_stored_path(consult.repository_root());
    let translated = prefrontal_core::stored_path::resolve_stored_path(path);
    let requested = translated.as_path();
    let mut candidates = Vec::new();
    for include in includes
        .iter()
        .filter(|include| !include.prompt_named && include.is_text())
    {
        let original = include
            .foreign
            .as_ref()
            .map(|source| prefrontal_core::stored_path::resolve_stored_path(&source.original_path))
            .unwrap_or_else(|| {
                prefrontal_core::stored_path::resolve_stored_path(repository.join(&include.path))
            });
        let origin = original.parent().ok_or_else(|| {
            ManagerOpError::corrupt(format!(
                "evidence include record {} has no origin directory",
                include.path
            ))
        })?;
        let target = if path == include.path {
            original.clone()
        } else if requested.is_absolute() {
            requested.to_path_buf()
        } else {
            repository.join(include_repo_relative(
                &repository,
                &repository.join(requested),
            )?)
        };
        // Lexical containment prevents '..' from granting a neighboring origin.
        if let Ok(relative) = include_repo_relative(origin, &target) {
            if origin.join(&relative).is_file() {
                let root = origin.canonicalize().map_err(|error| {
                    ManagerOpError::executor(format!(
                        "evidence include record {} origin: {error}",
                        include.path
                    ))
                })?;
                let target = root.join(relative).to_string_lossy().into_owned();
                let mut kind = kind.clone();
                match &mut kind {
                    ResolvedRequestKind::Read { path, .. }
                    | ResolvedRequestKind::Symbol { path, .. } => *path = target,
                    _ => unreachable!(),
                }
                candidates.push((root, kind));
            }
        }
    }
    // When nested origins both cover a target, use the narrowest approved root.
    candidates.sort_by_key(|(root, _)| std::cmp::Reverse(root.components().count()));
    Ok(candidates.into_iter().next())
}

pub fn freeze_origin_follow_up(
    consult: &ConsultRecord,
    origin: &Path,
    path: &str,
) -> Result<Vec<FrozenEvidenceInclude>, AftDirectError> {
    let requested =
        prefrontal_core::stored_path::resolve_stored_path(if Path::new(path).is_absolute() {
            PathBuf::from(path)
        } else {
            origin.join(path)
        });
    let relative = include_repo_relative(origin, &requested)
        .map_err(|error| AftDirectError::InvalidReply(error.message))?;
    let mut frozen = freeze_repository_evidence_from_source(
        origin,
        &origin.join(relative),
        consult.evidence_head_sha.as_deref().unwrap_or(""),
        &[],
        false,
        true,
    )
    .map_err(|error| AftDirectError::InvalidReply(error.message))?;
    let repository = PathBuf::from(consult.repository_root());
    for file in &mut frozen {
        let source = file.record.foreign.as_ref().ok_or_else(|| {
            AftDirectError::InvalidReply(format!(
                "evidence include record {} lacks origin",
                file.record.path
            ))
        })?;
        if let Ok(relative) = Path::new(&source.original_path).strip_prefix(&repository) {
            file.record.path =
                prefrontal_process::git_relative_key(&relative.to_string_lossy()).into_owned();
        }
    }
    Ok(frozen)
}

pub fn mention_note(
    path: String,
    mode: crate::consult::named_paths::NamedPathMode,
    notes: Vec<String>,
) -> NamedPathCandidate {
    NamedPathCandidate {
        named: crate::consult::named_paths::NamedPath {
            path,
            bytes: 0,
            sha256: String::new(),
            symbols: Vec::new(),
            mode,
            notes,
        },
        bytes: Vec::new(),
    }
}

pub fn skipped_evidence_include(
    path: String,
    foreign: Option<ForeignEvidenceSource>,
    reason: &str,
) -> FrozenEvidenceInclude {
    FrozenEvidenceInclude {
        record: EvidenceIncludeRecord {
            path,
            sha256: String::new(),
            bytes: 0,
            file_sha256: None,
            file_bytes: None,
            placed_bytes: None,
            prompt_named: false,
            foreign,
            selection: None,
            image: false,
            skip_reason: Some(reason.into()),
        },
        bytes: Vec::new(),
    }
}

pub fn stored_package_ceiling_estimates(
    prompt_json: &str,
) -> Result<BTreeMap<String, prefrontal_core::consult::PackageCeilingEstimate>, ManagerOpError> {
    let envelope: Value = serde_json::from_str(prompt_json)
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
    envelope
        .get("packageCeilingEstimates")
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .map(|estimates| estimates.unwrap_or_default())
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))
}

pub fn package_ceiling_estimate(
    class: &str,
    selection: &prefrontal_base::routing_cooldown::RouteSelectPanelResult,
) -> Result<prefrontal_core::consult::PackageCeilingEstimate, ManagerOpError> {
    let panel_width = selection
        .policy
        .as_ref()
        .map(prefrontal_core::consult::plan_view::seated_policy_width)
        .transpose()
        .map_err(ManagerOpError::corrupt)?
        .flatten()
        .unwrap_or(selection.members.len());
    Ok(prefrontal_core::consult::PackageCeilingEstimate {
        class: class.to_owned(),
        panel_width,
        seated_members: selection.members.len(),
        ceiling: seated_panel_package_ceiling(
            &selection
                .members
                .iter()
                .cloned()
                .map(Some)
                .collect::<Vec<_>>(),
        ),
        shortfall: selection.shortfall.clone(),
    })
}

pub const ATHENA_EVIDENCE_INCLUDE_LIMIT: u64 = 8 * 1024 * 1024;

pub fn evidence_range_suffix(spelling: &str) -> Option<(&str, (u32, u32))> {
    let (base, suffix) = spelling.rsplit_once(':')?;
    let (start, end) = suffix.split_once('-')?;
    if start.is_empty()
        || end.is_empty()
        || !start.bytes().all(|b| b.is_ascii_digit())
        || !end.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let start = start.trim_start_matches('0');
    let end = end.trim_start_matches('0');
    if start.is_empty() || start.len() > end.len() || (start.len() == end.len() && start > end) {
        return None;
    }
    let bounded = |digits: &str| {
        digits.bytes().fold(0u32, |value, digit| {
            value
                .saturating_mul(10)
                .saturating_add((digit - b'0') as u32)
        })
    };
    Some((base, (bounded(start), bounded(end))))
}

pub fn evidence_range_path(
    requested: &Path,
) -> Result<(PathBuf, Option<(u32, u32)>), ManagerOpError> {
    let spelling = requested.to_string_lossy();
    if let Some((base, range)) = evidence_range_suffix(&spelling) {
        let path = PathBuf::from(base);
        if path.is_dir() {
            return Err(evidence_intake_error(
                "evidence_path_refused",
                format!("range on directory {} is refused", path.display()),
            ));
        }
        if path.is_file() {
            return Ok((path, Some(range)));
        }
    }
    Ok((requested.to_path_buf(), None))
}

pub fn requested_include_matches(
    record: &EvidenceIncludeRecord,
    requested: &[String],
    repo_root: &Path,
) -> bool {
    let stored = record
        .foreign
        .as_ref()
        .map(|source| PathBuf::from(&source.original_path))
        .unwrap_or_else(|| repo_root.join(&record.path));
    let mut ranges = Vec::new();
    let mut whole = false;
    for spelling in requested {
        let literal = PathBuf::from(spelling);
        let literal = if literal.is_absolute() {
            literal
        } else {
            repo_root.join(literal)
        };
        let literal = literal.canonicalize().unwrap_or(literal);
        let (base, range) = if prefrontal_process::paths_equal(&literal, &stored) {
            (spelling.as_str(), None)
        } else {
            evidence_range_suffix(spelling)
                .map(|(base, range)| (base, Some(range)))
                .unwrap_or((spelling, None))
        };
        let path = PathBuf::from(base);
        let path = if path.is_absolute() {
            path
        } else {
            repo_root.join(path)
        };
        let path = path.canonicalize().unwrap_or(path);
        if prefrontal_process::paths_equal(&path, &stored)
            || (range.is_none() && prefrontal_process::path_starts_with(&stored, &path))
        {
            if let Some(range) = range {
                ranges.push(range);
            } else {
                whole = true;
            }
        }
    }
    let selected = record
        .selection
        .as_ref()
        .map(|selection| selection.ranges.as_slice())
        .unwrap_or_default();
    let excerpt = record
        .selection
        .as_ref()
        .is_some_and(|selection| selection.excerpt);
    if whole {
        return !excerpt;
    }
    if ranges.is_empty() {
        return false;
    }
    let total = record
        .selection
        .as_ref()
        .map(|selection| selection.total_lines)
        .unwrap_or_default();
    ranges = normalize_evidence_ranges(&ranges, total);
    excerpt && ranges == selected
}

pub fn normalize_evidence_ranges(ranges: &[(u32, u32)], total: u32) -> Vec<(u32, u32)> {
    if total == 0 {
        return Vec::new();
    }
    let mut ranges = ranges
        .iter()
        .map(|(start, end)| ((*start).min(total), (*end).min(total)))
        .collect::<Vec<_>>();
    ranges.sort_unstable();
    let mut merged = Vec::<(u32, u32)>::new();
    for (start, end) in ranges {
        if let Some(last) = merged
            .last_mut()
            .filter(|last| start <= last.1.saturating_add(1))
        {
            last.1 = last.1.max(end);
        } else {
            merged.push((start, end));
        }
    }
    merged
}

pub fn evidence_include_groups(
    paths: &[PathBuf],
) -> Result<std::collections::BTreeMap<PathBuf, Vec<(u32, u32)>>, ManagerOpError> {
    let mut groups = std::collections::BTreeMap::<PathBuf, Vec<(u32, u32)>>::new();
    let mut whole = std::collections::HashSet::new();
    for requested in paths {
        let (path, range) = evidence_range_path(requested)?;
        let path = path.canonicalize().unwrap_or(path);
        let ranges = groups.entry(path.clone()).or_default();
        if let Some(range) = range {
            ranges.push(range);
        } else {
            whole.insert(path);
        }
    }
    for path in whole {
        let ranges = groups.get_mut(&path).unwrap();
        if !ranges.is_empty() {
            // (0, 0) means the whole file was also requested; freezing uses it to record why ranges were ignored.
            *ranges = vec![(0, 0)];
        }
    }
    Ok(groups)
}

pub fn select_evidence_lines(
    bytes: Vec<u8>,
    ranges: &[(u32, u32)],
    blob_id: Option<String>,
    freeze: &str,
) -> Result<(Vec<u8>, EvidenceSelection), ManagerOpError> {
    let lines = bytes.split_inclusive(|b| *b == b'\n').collect::<Vec<_>>();
    let total_lines = lines.len() as u32;
    let mut notes = Vec::new();
    let whole = ranges.is_empty() || ranges == [(0, 0)];
    if ranges == [(0, 0)] {
        notes.push("whole-file include wins over range includes".into());
    }
    let mut selected = Vec::<(u32, u32)>::new();
    if !whole {
        for &(start, end) in ranges {
            if end > total_lines {
                notes.push(format!(
                    "range {start}-{end} clamped to {total_lines} lines"
                ));
            }
        }
        selected = normalize_evidence_ranges(ranges, total_lines);
    }
    let excerpt = if whole {
        bytes
    } else {
        let mut excerpt = String::new();
        let mut previous = None;
        for &(start, end) in &selected {
            if let Some(previous) = previous {
                excerpt.push_str(&format!(
                    "... lines {}-{} omitted ...\n",
                    previous + 1,
                    start - 1
                ));
            }
            let chunk = lines[(start - 1) as usize..end as usize].concat();
            let text = std::str::from_utf8(&chunk).map_err(|_| {
                evidence_intake_error(
                    "evidence_include_binary",
                    "selected evidence lines are binary",
                )
            })?;
            if chunk.contains(&0) {
                return Err(evidence_intake_error(
                    "evidence_include_binary",
                    "selected evidence lines are binary",
                ));
            }
            excerpt.push_str(&prefrontal_core::evidence::render::line_numbered_text(
                text, start,
            ));
            if !excerpt.ends_with('\n') {
                excerpt.push('\n');
            }
            previous = Some(end);
        }
        excerpt.into_bytes()
    };
    Ok((
        excerpt,
        EvidenceSelection {
            excerpt: !whole,
            ranges: selected,
            total_lines,
            blob_id,
            freeze: freeze.into(),
            notes,
            untracked: false,
        },
    ))
}

pub fn evidence_include_display(record: &EvidenceIncludeRecord) -> String {
    let path = record
        .foreign
        .as_ref()
        .map(|source| source.original_path.as_str())
        .unwrap_or(&record.path);
    match &record.selection {
        Some(selection) if selection.excerpt => format!(
            "{} (excerpt: lines {} of {} lines, {})",
            path,
            selection
                .ranges
                .iter()
                .map(|(start, end)| format!("{start}-{end}"))
                .collect::<Vec<_>>()
                .join(", "),
            selection.total_lines,
            selection
                .blob_id
                .as_ref()
                .map(|blob| format!("blob {blob}"))
                .unwrap_or_else(|| "working-tree bytes".into())
        ),
        _ => path.to_string(),
    }
}

pub fn evidence_intake_error(code: &'static str, message: impl Into<String>) -> ManagerOpError {
    ManagerOpError {
        code,
        message: message.into(),
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn freeze_evidence_includes(
    repo_root: &Path,
    includes: &[String],
) -> Result<Vec<FrozenEvidenceInclude>, ManagerOpError> {
    let head = String::from_utf8(foreign_evidence_git(repo_root, &["rev-parse", "HEAD"])?)
        .map_err(|_| evidence_intake_error("evidence_path_unresolved", "HEAD is not UTF-8"))?;
    freeze_evidence_includes_at(repo_root, includes, head.trim())
}

/// Freeze `includes` against `commit`, the commit the consult's evidence is
/// pinned at. A file or directory tracked at that commit is read from it, even
/// when the checkout (on another branch) does not have it; anything else (an
/// ignored plan or report, say) must exist on disk inside the repository.
pub fn freeze_evidence_includes_at(
    repo_root: &Path,
    includes: &[String],
    commit: &str,
) -> Result<Vec<FrozenEvidenceInclude>, ManagerOpError> {
    freeze_evidence_includes_with_images(repo_root, includes, commit, None)
}

pub(crate) fn freeze_evidence_includes_with_images(
    repo_root: &Path,
    includes: &[String],
    commit: &str,
    mut images: Option<&mut ImageBudget>,
) -> Result<Vec<FrozenEvidenceInclude>, ManagerOpError> {
    let paths = includes
        .iter()
        .map(|path| {
            let path = PathBuf::from(path);
            if path.is_absolute() {
                path
            } else {
                repo_root.join(path)
            }
        })
        .collect::<Vec<_>>();
    let head = commit;
    let mut frozen = Vec::new();
    let mut refusals = Vec::new();
    let groups = pinned_include_groups(repo_root, commit, &paths, &mut refusals);
    for (target, ranges) in groups {
        prefrontal_base::call_keepalive::blocking::check()
            .map_err(|error| evidence_intake_error("intake_cancelled", error.to_string()))?;
        let (path, directory) = match &target {
            IncludeTarget::Tracked { path, directory } => (path, *directory),
            IncludeTarget::OnDisk(path) => (path, path.is_dir()),
        };
        let includes = freeze_repository_evidence_with_images(
            repo_root,
            path,
            head.trim(),
            &ranges,
            directory,
            false,
            images.as_deref_mut(),
        );
        let includes = match includes.and_then(|includes| {
            refuse_include_that_froze_nothing(path, &includes)?;
            Ok(includes)
        }) {
            Ok(includes) => includes,
            Err(mut error) => {
                if !ranges.is_empty() && ranges != [(0, 0)] {
                    let names = ranges
                        .iter()
                        .map(|(start, end)| format!("{}:{start}-{end}", path.display()))
                        .collect::<Vec<_>>()
                        .join(", ");
                    error.message = format!("{names}: {}", error.message);
                }
                refusals.push(error);
                continue;
            }
        };
        for mut include in includes {
            let original = include
                .record
                .foreign
                .as_ref()
                .unwrap()
                .original_path
                .clone();
            include.record.path = Path::new(&original)
                .strip_prefix(repo_root)
                .map_err(|_| {
                    evidence_intake_error(
                        "evidence_include_outside_repo",
                        format!(
                            "{} is outside repository {}",
                            path.display(),
                            repo_root.display()
                        ),
                    )
                })?
                .to_string_lossy()
                .replace('\\', "/");
            include.record.foreign = None;
            frozen.push(include);
        }
    }
    refuse_unplaced_includes(refusals)?;
    frozen.sort_by(|a, b| a.record.path.cmp(&b.record.path));
    frozen.dedup_by(|a, b| a.record.path == b.record.path);
    enforce_evidence_include_total(&frozen)?;
    Ok(frozen)
}

/// Intake is atomic: report every failed include so callers can correct the
/// whole request before resubmitting it.
pub fn refuse_unplaced_includes(mut refusals: Vec<ManagerOpError>) -> Result<(), ManagerOpError> {
    if refusals.is_empty() {
        return Ok(());
    }
    let mut first = refusals.remove(0);
    for refusal in refusals {
        first.message.push_str(&format!("\n{}", refusal.message));
    }
    Err(first)
}

/// Refuse an include that froze no file. A directory whose every entry was
/// skipped (binaries, symlinks) or that holds nothing at all would otherwise
/// pass with no attachment, and the panel would reason as if the named source
/// did not exist.
pub fn refuse_include_that_froze_nothing(
    path: &Path,
    includes: &[FrozenEvidenceInclude],
) -> Result<(), ManagerOpError> {
    // Image limits leave a skipped-include record, even for one explicitly named image.
    if includes.iter().any(|include| {
        include.record.is_frozen()
            || matches!(
                include.record.skip_reason.as_deref(),
                Some(IMAGE_TOO_LARGE | IMAGE_BUDGET_EXHAUSTED)
            )
    }) {
        return Ok(());
    }
    let skipped = includes
        .iter()
        .filter_map(|include| include.record.skip_reason.as_deref())
        .collect::<Vec<_>>();
    let detail = if skipped.is_empty() {
        "it holds no files".to_string()
    } else {
        format!("all {} of its files were skipped ({})", skipped.len(), {
            let mut reasons = skipped
                .iter()
                .map(|reason| reason.trim_start_matches("skipped (").trim_end_matches(')'))
                .collect::<Vec<_>>();
            reasons.sort_unstable();
            reasons.dedup();
            reasons.join(", ")
        })
    };
    Err(evidence_intake_error(
        "evidence_include_empty",
        format!(
            "evidence include {} froze no files: {detail}",
            path.display()
        ),
    ))
}

/// Where an include's bytes come from: the pinned commit's tree, or the disk.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum IncludeTarget {
    /// A regular file or directory tracked at the pinned commit, named by its
    /// lexical path under the repository root.
    Tracked { path: PathBuf, directory: bool },
    /// Anything else, canonicalized on disk and inside the repository.
    OnDisk(PathBuf),
}

impl IncludeTarget {
    fn is_dir(&self) -> bool {
        match self {
            IncludeTarget::Tracked { directory, .. } => *directory,
            IncludeTarget::OnDisk(path) => path.is_dir(),
        }
    }
}

/// Group the requested includes by the file or directory each resolves to,
/// with the line ranges asked of it. A `:start-end` suffix selects lines when
/// the path before it names a file (at the pinned commit or on disk); a range
/// on a directory is refused. When a file is also requested whole, its ranges
/// become `(0, 0)` so freezing can record why they were ignored.
pub fn pinned_include_groups(
    repo_root: &Path,
    commit: &str,
    paths: &[PathBuf],
    refusals: &mut Vec<ManagerOpError>,
) -> std::collections::BTreeMap<IncludeTarget, Vec<(u32, u32)>> {
    let mut groups = std::collections::BTreeMap::<IncludeTarget, Vec<(u32, u32)>>::new();
    let mut whole = std::collections::HashSet::new();
    for requested in paths {
        let resolved = (|| {
            let spelling = requested.to_string_lossy();
            let ranged = match evidence_range_suffix(&spelling) {
                Some((base, range)) => {
                    match resolve_include_target(repo_root, commit, Path::new(base)) {
                        Ok(target) if target.is_dir() => {
                            return Err(evidence_intake_error(
                                "evidence_path_refused",
                                format!("range on directory {base} is refused"),
                            ));
                        }
                        Ok(target) => Some((target, range)),
                        Err(_) => None,
                    }
                }
                None => None,
            };
            Ok(match ranged {
                Some((target, range)) => (target, Some(range)),
                None => (resolve_include_target(repo_root, commit, requested)?, None),
            })
        })();
        let (target, range) = match resolved {
            Ok(resolved) => resolved,
            Err(error) => {
                refusals.push(error);
                continue;
            }
        };
        let ranges = groups.entry(target.clone()).or_default();
        if let Some(range) = range {
            ranges.push(range);
        } else {
            whole.insert(target);
        }
    }
    for target in whole {
        let ranges = groups.get_mut(&target).unwrap();
        if !ranges.is_empty() {
            *ranges = vec![(0, 0)];
        }
    }
    groups
}

/// Resolve one requested include. Its repository-relative path is worked out
/// from the spelling alone, so a file the checkout lacks can still be found at
/// the pinned commit, and `..` may not climb out of the repository. A regular
/// file or directory tracked at the commit is read from there. Anything else
/// (untracked, ignored, or a tracked symlink) must exist on disk, and its
/// canonical path, symlinks followed, must stay inside the repository.
pub fn resolve_include_target(
    repo_root: &Path,
    commit: &str,
    requested: &Path,
) -> Result<IncludeTarget, ManagerOpError> {
    let relative = include_repo_relative(repo_root, requested)?;
    let lexical = repo_root.join(&relative);
    if let Some(directory) = tracked_include_kind(repo_root, commit, &relative)? {
        return Ok(IncludeTarget::Tracked {
            path: lexical,
            directory,
        });
    }
    let canonical = prefrontal_core::stored_path::resolve_stored_path(&lexical).canonicalize().map_err(|error| evidence_intake_error(
        "evidence_path_unresolved",
        format!("evidence include {} cannot be resolved: {error}; it is not tracked at the pinned commit {commit} either", lexical.display()),
    ))?;
    if !canonical.starts_with(repo_root) {
        return Err(evidence_intake_error(
            "evidence_include_outside_repo",
            format!(
                "{} is outside repository {}",
                canonical.display(),
                repo_root.display()
            ),
        ));
    }
    Ok(IncludeTarget::OnDisk(canonical))
}

/// The path `requested` names relative to `repo_root`, resolved without the
/// disk: `.` is dropped and `..` steps up, refused once it would leave the
/// repository. A spelling outside the root as written (through a symlinked
/// parent such as macOS's /var) is retried through the canonical form of its
/// longest existing ancestor, which is refused if it lands outside.
pub fn include_repo_relative(
    repo_root: &Path,
    requested: &Path,
) -> Result<PathBuf, ManagerOpError> {
    use std::path::Component;
    let outside = || {
        evidence_intake_error(
            "evidence_include_outside_repo",
            format!(
                "{} is outside repository {}",
                requested.display(),
                repo_root.display()
            ),
        )
    };
    let mut normalized = PathBuf::new();
    for component in requested.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    return Err(outside());
                }
            }
            Component::Normal(part) => normalized.push(part),
        }
    }
    if let Ok(relative) = normalized.strip_prefix(repo_root) {
        return Ok(relative.to_path_buf());
    }
    let mut existing = normalized.clone();
    let mut missing = Vec::new();
    while existing.symlink_metadata().is_err() {
        match (
            existing.file_name().map(|name| name.to_os_string()),
            existing.parent().map(Path::to_path_buf),
        ) {
            (Some(name), Some(parent)) => {
                missing.push(name);
                existing = parent;
            }
            _ => return Err(outside()),
        }
    }
    let mut resolved = existing.canonicalize().map_err(|_| outside())?;
    resolved.extend(missing.iter().rev());
    resolved
        .strip_prefix(repo_root)
        .map(Path::to_path_buf)
        .map_err(|_| outside())
}

/// Whether `relative` is a regular file (`Some(false)`) or a directory
/// (`Some(true)`) in `commit`'s tree. Anything else, including a symlink or a
/// submodule, is `None`, so the caller looks for it on disk instead.
pub fn tracked_include_kind(
    repo_root: &Path,
    commit: &str,
    relative: &Path,
) -> Result<Option<bool>, ManagerOpError> {
    let relative = relative.to_string_lossy().replace('\\', "/");
    if relative.is_empty() {
        return Ok(Some(true));
    }
    let listing = foreign_evidence_git(repo_root, &["ls-tree", "-z", commit, "--", &relative])?;
    for entry in listing
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
    {
        let Ok(entry) = std::str::from_utf8(entry) else {
            continue;
        };
        let Some((metadata, path)) = entry.split_once('\t') else {
            continue;
        };
        if path != relative {
            continue;
        }
        let mut fields = metadata.split_whitespace();
        let mode = fields.next().unwrap_or_default();
        let kind = fields.next().unwrap_or_default();
        return Ok(match (kind, mode) {
            ("tree", _) => Some(true),
            ("blob", "100644" | "100755") => Some(false),
            _ => None,
        });
    }
    Ok(None)
}

/// Refuse an include set whose files, excluding those the prompt only
/// mentioned, together exceed the include byte limit. Measure frozen excerpts,
/// including sets assembled from more than one freeze, such as a refire's
/// inherited files plus newly named ones.
pub fn enforce_evidence_include_total(
    includes: &[FrozenEvidenceInclude],
) -> Result<(), ManagerOpError> {
    let counted = includes
        .iter()
        .filter(|include| !include.record.prompt_named && include.record.is_text())
        .map(|include| {
            (
                evidence_include_display(&include.record),
                include.record.bytes,
            )
        })
        .collect::<Vec<_>>();
    let total = counted.iter().map(|(_, bytes)| *bytes).sum::<u64>();
    if total > ATHENA_EVIDENCE_INCLUDE_LIMIT {
        let files = counted
            .iter()
            .map(|(path, bytes)| (path.as_str(), *bytes))
            .collect::<Vec<_>>();
        return Err(evidence_intake_error(
            "evidence_include_too_large",
            format!(
                "evidence includes total {total} bytes across {} files; makes the set {total} bytes (limit {ATHENA_EVIDENCE_INCLUDE_LIMIT} bytes). {}",
                files.len(),
                size_refusal_listing(&files)
            ),
        ));
    }
    Ok(())
}

/// How many files a size refusal names; the rest are counted, and the whole
/// list goes to a file in the caller's report directory.
pub const SIZE_REFUSAL_LISTED: usize = 10;

/// Separates a size refusal's compact text from its full file list. The list
/// rides on the error only until `publish_size_refusal_list` writes it to the
/// report directory and puts the file's path in its place, so a refusal over a
/// set of hundreds of files stays short.
pub const SIZE_REFUSAL_FULL_LIST: &str = "\n\u{1e}full evidence list\u{1e}\n";
