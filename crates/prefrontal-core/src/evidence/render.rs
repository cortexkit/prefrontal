//! Deterministic markdown renderer for Evidence IR.
//!
//! Callers pass the set of evidence units to render. The output depends only on those units plus a
//! watermark that lets member views show what changed since the last render.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::evidence::types::{
    EvidencePayload, EvidenceUnit, GitFactEvidence, IncludeEvidence, RelationEndpoint,
    RelationEvidence, SearchTraceEvidence, SignatureEvidence, SnippetEvidence,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnippetResolutionStats {
    pub attempted: usize,
    pub successful: usize,
    pub failed: usize,
}

impl SnippetResolutionStats {
    pub fn is_degraded(self) -> bool {
        self.attempted > 0 && self.failed.saturating_mul(2) > self.attempted
    }
}

pub fn snippet_resolution_stats(units: &[EvidenceUnit]) -> SnippetResolutionStats {
    snippet_resolution_stats_for_refs(&units.iter().collect::<Vec<_>>())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvidencePackageProvenance<'a> {
    pub evidence_head_sha: &'a str,
    pub mixed_snapshot: Option<&'a str>,
    /// Every gather attempt failed and the consult fell back to the evidence it
    /// already held (its frozen includes). The snapshot says so, so a reader
    /// cannot take the included files for gathered evidence.
    pub gather_failed: bool,
}

pub fn render_package(units: &[EvidenceUnit]) -> String {
    render_package_for_path(units, None, None)
}

pub fn render_package_with_root(units: &[EvidenceUnit], root: &Path) -> String {
    render_package_for_path(units, Some(root), None)
}

pub fn render_package_with_root_and_provenance(
    units: &[EvidenceUnit],
    root: &Path,
    provenance: EvidencePackageProvenance<'_>,
) -> String {
    render_package_for_path(units, Some(root), Some(provenance))
}

pub fn render_package_header_with_root(units: &[EvidenceUnit], root: &Path) -> String {
    render_package_header_for_path(units, Some(root), None)
}

pub fn render_package_header_with_root_and_provenance(
    units: &[EvidenceUnit],
    root: &Path,
    provenance: EvidencePackageProvenance<'_>,
) -> String {
    render_package_header_for_path(units, Some(root), Some(provenance))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberViewParts {
    pub package: String,
    pub correction_digest: String,
}

fn render_package_for_path(
    units: &[EvidenceUnit],
    root: Option<&Path>,
    provenance: Option<EvidencePackageProvenance<'_>>,
) -> String {
    let superseded = superseded_ids(units);
    let live_units = sorted_units(units)
        .into_iter()
        .filter(|unit| !superseded.contains(unit.id.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    let live_sorted = sorted_units(&live_units);
    let stats = snippet_resolution_stats_for_refs(&live_sorted);
    let degraded = stats.is_degraded();
    let mut out = String::new();
    render_provenance_notice(&mut out, &live_sorted, provenance);
    render_degraded_notice(&mut out, stats, root);
    render_package_sections(&mut out, &live_sorted, None, degraded);
    if !degraded {
        render_footer(&mut out, &live_sorted, provenance);
    }
    finish_markdown(out)
}

fn render_package_header_for_path(
    units: &[EvidenceUnit],
    root: Option<&Path>,
    provenance: Option<EvidencePackageProvenance<'_>>,
) -> String {
    let superseded = superseded_ids(units);
    let live_units = sorted_units(units)
        .into_iter()
        .filter(|unit| !superseded.contains(unit.id.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    let live_sorted = sorted_units(&live_units);
    let stats = snippet_resolution_stats_for_refs(&live_sorted);
    let degraded = stats.is_degraded();
    let mut out = String::new();
    render_provenance_notice(&mut out, &live_sorted, provenance);
    render_degraded_notice(&mut out, stats, root);
    render_interpretation_section(&mut out, &live_sorted, degraded);
    render_coverage_manifest_section(&mut out, &live_sorted, degraded);
    render_section_sizes(&mut out, &live_sorted, degraded);
    if !degraded {
        render_footer(&mut out, &live_sorted, provenance);
    }
    finish_markdown(out)
}

pub fn render_member_view_parts(
    units: &[EvidenceUnit],
    prev_round_watermark: usize,
) -> MemberViewParts {
    render_member_view_parts_with_root(units, prev_round_watermark, None)
}

pub fn render_member_view_parts_with_root(
    units: &[EvidenceUnit],
    prev_round_watermark: usize,
    root: Option<&Path>,
) -> MemberViewParts {
    render_member_view_parts_with_root_and_provenance(units, prev_round_watermark, root, None)
}

pub fn render_member_view_parts_with_root_and_provenance(
    units: &[EvidenceUnit],
    prev_round_watermark: usize,
    root: Option<&Path>,
    provenance: Option<EvidencePackageProvenance<'_>>,
) -> MemberViewParts {
    let superseded = superseded_ids(units);
    let live_units: Vec<EvidenceUnit> = sorted_units(units)
        .into_iter()
        .filter(|unit| !superseded.contains(unit.id.as_str()))
        .cloned()
        .collect();
    let live_sorted = sorted_units(&live_units);
    let replacement_index = replacement_index(units);
    let added = ids_after_watermark(units, prev_round_watermark);
    let superseded_since = superseded_since_watermark(units, prev_round_watermark);

    let mut correction_digest = String::new();
    render_superseded_index(&mut correction_digest, units, &replacement_index);
    render_delta_digest(
        &mut correction_digest,
        prev_round_watermark,
        &added,
        &superseded_since,
    );
    let stats = snippet_resolution_stats_for_refs(&live_sorted);
    let degraded = stats.is_degraded();
    let mut package = String::from("## Current Snapshot\n\n");
    render_provenance_notice(&mut package, &live_sorted, provenance);
    render_degraded_notice(&mut package, stats, root);
    render_package_sections(
        &mut package,
        &live_sorted,
        Some(prev_round_watermark),
        degraded,
    );
    if !degraded {
        render_footer(&mut package, &live_sorted, provenance);
    }
    MemberViewParts {
        package: finish_markdown(package),
        correction_digest: finish_markdown(correction_digest),
    }
}

/// Render only what a later round adds to a seat's earlier prompt.
///
/// A panel seat's prompt is append-only across rounds: the next round's prompt
/// starts with the previous round's prompt byte for byte, so the provider can
/// reuse the cached prefix. The earlier evidence is therefore never re-rendered.
/// This renders the units gathered after `prev_round_watermark` under a single
/// `### Increment through ev-N` heading (N is `watermark`), and lists every
/// earlier unit one of them replaces, so the reader knows the later version wins.
///
/// `package` is empty when no unit was added. `correction_digest` names only the
/// replacements this increment introduces, followed by the usual delta digest.
pub fn render_member_increment_parts(
    units: &[EvidenceUnit],
    prev_round_watermark: usize,
    watermark: usize,
    root: Option<&Path>,
) -> MemberViewParts {
    let superseded = superseded_ids(units);
    let added_units: Vec<&EvidenceUnit> = sorted_units(units)
        .into_iter()
        .filter(|unit| id_number(&unit.id).unwrap_or(0) > prev_round_watermark)
        .collect();
    let live_added: Vec<&EvidenceUnit> = added_units
        .iter()
        .copied()
        .filter(|unit| !superseded.contains(unit.id.as_str()))
        .collect();
    let added = ids_after_watermark(units, prev_round_watermark);
    let superseded_since = superseded_since_watermark(units, prev_round_watermark);
    let introduced: BTreeMap<String, Vec<String>> = replacement_index(units)
        .into_iter()
        .filter_map(|(old_id, replacements)| {
            let replacements: Vec<String> = replacements
                .into_iter()
                .filter(|id| id_number(id).unwrap_or(0) > prev_round_watermark)
                .collect();
            (!replacements.is_empty()).then_some((old_id, replacements))
        })
        .collect();

    let mut correction_digest = String::new();
    render_superseded_index(&mut correction_digest, units, &introduced);
    render_delta_digest(
        &mut correction_digest,
        prev_round_watermark,
        &added,
        &superseded_since,
    );

    let mut package = String::new();
    if !added_units.is_empty() {
        package.push_str(&format!("### Increment through ev-{watermark}\n\n"));
        if prev_round_watermark > 0 {
            package.push_str(&format!(
                "Evidence gathered after ev-{prev_round_watermark}. A section here that replaces an earlier evidence id is the version in force; ignore the earlier section.\n\n"
            ));
        }
        if !introduced.is_empty() {
            package.push_str("#### Replaces earlier evidence\n\n");
            for (old_id, replacements) in &introduced {
                let replacement_text = replacements
                    .iter()
                    .map(|id| format!("`{id}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                package.push_str(&format!(
                    "- {replacement_text} supersedes `{old_id}`; the earlier `{old_id}` section above is no longer in force\n"
                ));
            }
            package.push('\n');
        }
        let stats = snippet_resolution_stats_for_refs(&live_added);
        let degraded = stats.is_degraded();
        render_degraded_notice(&mut package, stats, root);
        render_include_section(&mut package, &live_added);
        if live_added
            .iter()
            .any(|unit| matches!(unit.payload, EvidencePayload::Interpretation(_)))
        {
            render_interpretation_section(&mut package, &live_added, degraded);
        }
        render_code_section(&mut package, &live_added, None, degraded);
        render_relations_section(&mut package, &live_added);
        render_git_facts_section(&mut package, &live_added);
        render_search_traces_section(&mut package, &live_added);
        render_coverage_manifest_section(&mut package, &live_added, degraded);
    }
    MemberViewParts {
        package: finish_markdown(package),
        correction_digest: finish_markdown(correction_digest),
    }
}

fn render_package_sections(
    out: &mut String,
    units: &[&EvidenceUnit],
    code_watermark: Option<usize>,
    degraded: bool,
) {
    render_include_section(out, units);
    render_interpretation_section(out, units, degraded);
    render_code_section(out, units, code_watermark, degraded);
    render_relations_section(out, units);
    render_git_facts_section(out, units);
    render_search_traces_section(out, units);
    render_coverage_manifest_section(out, units, degraded);
}

fn render_provenance_notice(
    out: &mut String,
    units: &[&EvidenceUnit],
    provenance: Option<EvidencePackageProvenance<'_>>,
) {
    let evidence_head_sha = provenance
        .map(|value| value.evidence_head_sha)
        .filter(|value| !value.is_empty())
        .or_else(|| {
            units
                .iter()
                .min_by_key(|unit| id_sort_key(unit))
                .map(|unit| unit.gathered_at_git_head.as_str())
        });
    let mixed_snapshot = provenance.and_then(|value| value.mixed_snapshot);
    if evidence_head_sha.is_none() && mixed_snapshot.is_none() {
        return;
    }
    out.push_str("## Evidence snapshot\n\n");
    if let Some(head) = evidence_head_sha {
        out.push_str(&evidence_snapshot_lines(
            units,
            short_git_head(head),
            provenance.is_some_and(|value| value.gather_failed),
        ));
    }
    if let Some(detail) = mixed_snapshot {
        out.push_str(&format!("\nMIXED SNAPSHOT: {detail}\n"));
    }
    out.push('\n');
}

/// What the package's evidence is, pinned to its commit: the frozen include
/// files and the units a gather added are named apart. One line "evidence
/// gathered at <head>" over a package of includes alone told a reader a gather
/// had run when every gather attempt had failed.
fn evidence_snapshot_lines(units: &[&EvidenceUnit], head: &str, gather_failed: bool) -> String {
    let included = units
        .iter()
        .filter(|unit| matches!(unit.payload, EvidencePayload::Include(_)))
        .count();
    let gathered = units.len() - included;
    let mut lines = String::new();
    if included > 0 {
        lines.push_str(&format!("{included} included files frozen at {head}\n"));
    }
    if gather_failed {
        lines.push_str("gather: none succeeded");
        if gathered > 0 {
            lines.push_str(&format!("; {gathered} other evidence units at {head}"));
        }
        lines.push('\n');
    } else if gathered > 0 {
        lines.push_str(&format!("{gathered} evidence units gathered at {head}\n"));
    }
    if lines.is_empty() {
        lines.push_str(&format!("no evidence units; snapshot pinned at {head}\n"));
    }
    lines
}

/// Repository-relative file paths explicitly cited by rendered evidence.
pub fn cited_paths(units: &[EvidenceUnit]) -> BTreeSet<String> {
    let superseded = superseded_ids(units);
    let mut paths = BTreeSet::new();
    for unit in units
        .iter()
        .filter(|unit| !superseded.contains(unit.id.as_str()))
    {
        match &unit.payload {
            EvidencePayload::Include(include) => {
                paths.insert(include.path.clone());
            }
            EvidencePayload::Snippet(snippet) => {
                paths.insert(snippet.path.clone());
            }
            EvidencePayload::Signature(signature) => {
                paths.insert(signature.path.clone());
            }
            EvidencePayload::Relation(relation) => {
                paths.insert(relation.from.path.clone());
                paths.insert(relation.to.path.clone());
            }
            EvidencePayload::GitFact(fact) => {
                if let Some(path) = &fact.path {
                    paths.insert(path.clone());
                }
            }
            EvidencePayload::Interpretation(interpretation) => {
                paths.extend(interpretation.scope_resolved.iter().cloned());
            }
            EvidencePayload::SearchTrace(_)
            | EvidencePayload::Omission(_)
            | EvidencePayload::ImageInclude(_) => {}
        }
    }
    paths
        .into_iter()
        .map(|path| path.trim_start_matches("./").to_string())
        .filter(|path| !path.is_empty())
        .collect()
}

fn render_degraded_notice(out: &mut String, stats: SnippetResolutionStats, root: Option<&Path>) {
    if !stats.is_degraded() {
        return;
    }
    let root = root
        .map(|root| root.display().to_string())
        .unwrap_or_else(|| "<root unavailable>".to_string());
    out.push_str("# DEGRADED EVIDENCE PACKAGE\n\n");
    out.push_str(&format!(
        "WARNING: {} of {} snippet resolutions failed: paths resolved against `{root}`. This package is incomplete and must not be treated as fully verified.\n\n",
        stats.failed, stats.attempted
    ));
}

fn snippet_resolution_stats_for_refs(units: &[&EvidenceUnit]) -> SnippetResolutionStats {
    let mut stats = SnippetResolutionStats {
        attempted: 0,
        successful: 0,
        failed: 0,
    };
    for unit in units {
        match &unit.payload {
            EvidencePayload::Snippet(snippet) => {
                stats.attempted += 1;
                if snippet_was_read_successfully(unit, snippet) {
                    stats.successful += 1;
                } else {
                    stats.failed += 1;
                }
            }
            EvidencePayload::Omission(omission) if is_failed_snippet_omission(omission) => {
                stats.attempted += 1;
                stats.failed += 1;
            }
            _ => {}
        }
    }
    stats
}

fn snippet_was_read_successfully(unit: &EvidenceUnit, snippet: &SnippetEvidence) -> bool {
    unit.source
        .args
        .get("readOk")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(snippet.file_total_lines > 0 || !snippet.text.is_empty())
}

fn snippet_read_lines(snippet: &SnippetEvidence) -> usize {
    snippet
        .text
        .lines()
        .filter(|line| !line.starts_with("[truncated at line "))
        .count()
}

fn is_failed_snippet_omission(omission: &crate::evidence::types::OmissionEvidence) -> bool {
    omission
        .what
        .strip_prefix("unresolvable snippet ")
        .is_some_and(|candidate| candidate.contains(':') && candidate.contains('-'))
}

fn finish_markdown(mut out: String) -> String {
    while out.ends_with("\n\n") {
        out.pop();
    }
    out
}

fn render_include_section(out: &mut String, units: &[&EvidenceUnit]) {
    let mut includes = units
        .iter()
        .filter_map(|unit| match &unit.payload {
            EvidencePayload::Include(include) => Some((*unit, include)),
            _ => None,
        })
        .collect::<Vec<_>>();
    if includes.is_empty() {
        return;
    }
    includes.sort_by(|(left_unit, left), (right_unit, right)| {
        (left.path.as_str(), id_sort_key(left_unit))
            .cmp(&(right.path.as_str(), id_sort_key(right_unit)))
    });
    out.push_str("## Included files\n\n");
    if includes.iter().any(|(unit, _)| {
        unit.source
            .args
            .pointer("/selection/excerpt")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    }) {
        out.push_str("For excerpts, file sha256 and bytes identify the full frozen file; excerpt sha256 and bytes identify only the attached lines.\n\n");
    }
    for (unit, include) in includes {
        render_include(out, unit, include);
    }
}

fn render_include(out: &mut String, unit: &EvidenceUnit, include: &IncludeEvidence) {
    let placed_bytes = include
        .placed_bytes
        .unwrap_or(include.text.len() as u64)
        .min(include.bytes);
    let truncated = include.truncated || placed_bytes < include.bytes;
    let selection = unit.source.args.get("selection");
    let excerpt = selection
        .and_then(|selection| selection.get("excerpt"))
        .and_then(serde_json::Value::as_bool)
        == Some(true);
    let placement = if truncated {
        format!("truncated ({placed_bytes} bytes placed)")
    } else {
        "whole".to_string()
    };
    if excerpt {
        let ranges = selection
            .and_then(|selection| selection.get("ranges"))
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|range| {
                Some(format!(
                    "{}-{}",
                    range.get(0)?.as_u64()?,
                    range.get(1)?.as_u64()?
                ))
            })
            .collect::<Vec<_>>()
            .join(", ");
        let ranges = if ranges.is_empty() { "none" } else { &ranges };
        let total = selection
            .and_then(|selection| selection.get("totalLines"))
            .and_then(serde_json::Value::as_u64)
            .unwrap_or_default();
        let file_sha256 = unit
            .source
            .args
            .get("fileSha256")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(&include.sha256);
        let file_bytes = unit
            .source
            .args
            .get("fileBytes")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(include.bytes);
        let placement = if truncated {
            format!("excerpt (lines {ranges} of {total}; truncated ({placed_bytes} of {} excerpt bytes))", include.bytes)
        } else {
            format!("excerpt (lines {ranges} of {total})")
        };
        out.push_str(&format!(
            "### {} include `{}` | file sha256 `{file_sha256}` | file bytes: {file_bytes} | placed: {placement}\n\n**excerpt sha256 `{}` | excerpt bytes: {}**\n\n",
            unit.id, include.path, include.sha256, include.bytes
        ));
    } else {
        out.push_str(&format!(
            "### {} include `{}` | sha256 `{}` | bytes: {} | placed: {}\n\n",
            unit.id, include.path, include.sha256, include.bytes, placement
        ));
    }
    if truncated {
        out.push_str(&format!(
            "**TRUNCATED INCLUDE: truncated: true; placed {placed_bytes} of {} bytes.**\n\n",
            include.bytes
        ));
    }
    if let Some(selection) = selection {
        if let Some(ranges) = selection
            .get("ranges")
            .and_then(serde_json::Value::as_array)
            .filter(|ranges| {
                !ranges.is_empty()
                    || selection
                        .get("excerpt")
                        .and_then(serde_json::Value::as_bool)
                        == Some(true)
            })
        {
            let ranges = ranges
                .iter()
                .filter_map(|range| {
                    Some(format!(
                        "{}-{}",
                        range.get(0)?.as_u64()?,
                        range.get(1)?.as_u64()?
                    ))
                })
                .collect::<Vec<_>>()
                .join(", ");
            let ranges = if ranges.is_empty() {
                "none".to_string()
            } else {
                ranges
            };
            let total = selection
                .get("totalLines")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or_default();
            out.push_str(&format!(
                "**excerpt: lines {ranges} of {total} lines; other lines not attached**\n\n"
            ));
        }
    }
    render_fenced(out, None, &include.text);
}

fn render_interpretation_section(out: &mut String, units: &[&EvidenceUnit], degraded: bool) {
    out.push_str("## What this package covers\n\n");
    if degraded {
        out.push_str(
            "WARNING: The interpretation below is backed by failed snippet reads; verify every claim against the repository before relying on it.\n\n",
        );
    }
    let interpretation = units.iter().rev().find_map(|unit| match &unit.payload {
        EvidencePayload::Interpretation(interpretation) => Some(interpretation),
        _ => None,
    });

    match interpretation {
        Some(interpretation) => {
            out.push_str(&interpretation.request_as_understood);
            out.push_str("\n\n");
            out.push_str(&render_scope_line(&interpretation.scope_resolved));
        }
        None => {
            out.push_str("No request interpretation recorded.\n\n");
            out.push_str("Scope: none recorded.");
        }
    }
    out.push_str("\n\n");
}

fn render_scope_line(scope_resolved: &[String]) -> String {
    if scope_resolved.is_empty() {
        return "Scope: none recorded.".to_string();
    }

    format!(
        "Scope: {}",
        scope_resolved
            .iter()
            .map(|scope| format!("`{scope}`"))
            .collect::<Vec<_>>()
            .join(", "),
    )
}

fn render_code_section(
    out: &mut String,
    units: &[&EvidenceUnit],
    code_watermark: Option<usize>,
    degraded: bool,
) {
    let mut code_units: Vec<&EvidenceUnit> = units
        .iter()
        .copied()
        .filter(|unit| {
            matches!(
                unit.payload,
                EvidencePayload::Snippet(_) | EvidencePayload::Signature(_)
            )
        })
        .collect();
    if code_units.is_empty() {
        return;
    }

    code_units.sort_by(|a, b| code_sort_key(a).cmp(&code_sort_key(b)));

    out.push_str("## Code\n\n");
    if let Some(watermark) = code_watermark.filter(|watermark| *watermark > 0) {
        let previous: Vec<_> = code_units
            .iter()
            .copied()
            .filter(|unit| id_number(&unit.id).unwrap_or(usize::MAX) <= watermark)
            .collect();
        let added: Vec<_> = code_units
            .iter()
            .copied()
            .filter(|unit| id_number(&unit.id).unwrap_or(usize::MAX) > watermark)
            .collect();
        if !previous.is_empty() {
            out.push_str(&format!("### Increment through ev-{watermark}\n\n"));
            render_code_units(out, &previous, degraded);
        }
        if !added.is_empty() {
            out.push_str(&format!("### Increment after ev-{watermark}\n\n"));
            render_code_units(out, &added, degraded);
        }
    } else {
        render_code_units(out, &code_units, degraded);
    }
}

fn render_code_units(out: &mut String, units: &[&EvidenceUnit], degraded: bool) {
    let mut rendered_files = BTreeSet::new();
    for unit in units {
        match &unit.payload {
            EvidencePayload::Snippet(snippet) => {
                let key = snippet_file_key(unit, snippet);
                if !rendered_files.insert(key.clone()) {
                    continue;
                }
                let snippets = units
                    .iter()
                    .filter_map(|candidate| match &candidate.payload {
                        EvidencePayload::Snippet(candidate_snippet)
                            if snippet_file_key(candidate, candidate_snippet) == key =>
                        {
                            Some((*candidate, candidate_snippet))
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                render_snippet_file_heading(out, key.0.as_deref(), &key.1);
                for (candidate, candidate_snippet) in snippets {
                    render_snippet(out, candidate, candidate_snippet, degraded);
                }
            }
            EvidencePayload::Signature(signature) => render_signature(out, unit, signature),
            _ => {}
        }
    }
}

fn snippet_file_key(unit: &EvidenceUnit, snippet: &SnippetEvidence) -> (Option<String>, String) {
    (
        unit.source
            .args
            .get("repo")
            .and_then(serde_json::Value::as_str)
            .filter(|repo| !repo.is_empty())
            .map(str::to_string),
        snippet.path.clone(),
    )
}

fn render_snippet_file_heading(out: &mut String, repo: Option<&str>, path: &str) {
    match repo {
        Some(repo) => out.push_str(&format!("### File `{repo}:{path}`\n\n")),
        None => out.push_str(&format!("### File `{path}`\n\n")),
    }
}

fn render_snippet(
    out: &mut String,
    unit: &EvidenceUnit,
    snippet: &SnippetEvidence,
    degraded: bool,
) {
    let accounting = if degraded {
        if snippet_was_read_successfully(unit, snippet) {
            format!(" [read_ok: {} lines]", snippet_read_lines(snippet))
        } else {
            " [read_failed: 0 lines]".to_string()
        }
    } else {
        String::new()
    };
    let source_identity = snippet
        .source_sha256
        .as_deref()
        .map(|sha256| format!(" | file sha256 `{sha256}`"))
        .unwrap_or_default();
    out.push_str(&format!(
        "#### {} lines {}-{}{}{}\n\n",
        unit.id, snippet.start_line, snippet.end_line, accounting, source_identity
    ));

    // A snippet that ends is indistinguishable from a file that ended unless the artifact says which.
    let total = snippet.file_total_lines;
    let mechanically_cut = snippet.truncated || snippet_has_legacy_truncation_marker(snippet);
    let complete = snippet.complete == Some(true)
        && !mechanically_cut
        && snippet.start_line == 1
        && total > 0
        && snippet.end_line >= total;
    let extent = if complete {
        format!("**Extent: COMPLETE — entire file, {total} total lines.**\n\n")
    } else if snippet.complete.is_none() {
        if total > 0 {
            format!(
                "**Extent: UNVERIFIED — showing lines {}-{} of {total} total lines; completeness was not recorded.**\n\n",
                snippet.start_line, snippet.end_line
            )
        } else {
            format!(
                "**Extent: UNVERIFIED — showing lines {}-{}; total lines and completeness were not recorded.**\n\n",
                snippet.start_line, snippet.end_line
            )
        }
    } else if total > 0 {
        format!(
            "**Extent: INCOMPLETE — showing lines {}-{} of {total} total lines.**\n\n",
            snippet.start_line, snippet.end_line
        )
    } else {
        format!(
            "**Extent: INCOMPLETE — showing lines {}-{}; total line count is unknown.**\n\n",
            snippet.start_line, snippet.end_line
        )
    };
    out.push_str(&extent);

    let mut rendered = String::new();
    if snippet.complete.is_none() {
        rendered.push_str("[UNVERIFIED EXTENT: snippet completeness was not recorded; do not treat this as the complete contents of the file]\n");
    } else if !complete && snippet.start_line > 1 {
        let omitted = snippet.start_line - 1;
        rendered.push_str(&format!(
            "[TRUNCATED: lines 1-{omitted} omitted, {omitted} earlier entries in file]\n"
        ));
    }
    rendered.push_str(&line_numbered_text(
        &snippet_text_without_legacy_marker(&snippet.text),
        snippet.start_line,
    ));
    if !rendered.ends_with('\n') {
        rendered.push('\n');
    }
    if complete {
        rendered.push_str(&format!("[END OF FILE: complete, {total} total lines]\n"));
    } else if snippet.complete.is_some() && total > snippet.end_line {
        let first = snippet.end_line.saturating_add(1);
        let omitted = total - snippet.end_line;
        rendered.push_str(&format!(
            "[TRUNCATED: lines {first}-{total} omitted, {omitted} more entries in file]\n"
        ));
    } else if mechanically_cut {
        for range in &snippet.omitted_line_ranges {
            let omitted = range
                .end_line
                .saturating_sub(range.start_line)
                .saturating_add(1);
            rendered.push_str(&format!(
                "[TRUNCATED: lines {}-{} omitted, {omitted} more entries in requested range]\n",
                range.start_line, range.end_line
            ));
        }
    } else if snippet.complete == Some(false)
        && snippet.start_line == 1
        && total <= snippet.end_line
    {
        rendered.push_str(
            "[TRUNCATED: omitted range unknown; the recorder declared that this is not the complete file]\n",
        );
    }
    render_fenced(out, Some(&snippet.lang), &rendered);
}

fn snippet_has_legacy_truncation_marker(snippet: &SnippetEvidence) -> bool {
    snippet
        .text
        .lines()
        .any(|line| line.starts_with("[truncated at line "))
}

fn snippet_text_without_legacy_marker(text: &str) -> String {
    text.split_inclusive('\n')
        .filter(|segment| !segment.starts_with("[truncated at line "))
        .collect()
}

fn render_signature(out: &mut String, unit: &EvidenceUnit, signature: &SignatureEvidence) {
    out.push_str(&format!(
        "### {} `{}`:{}-{}: `{}` ({})\n\n",
        unit.id,
        signature.path,
        signature.start_line,
        signature.end_line,
        signature.symbol,
        signature.symbol_kind,
    ));
    if !signature.container_chain.is_empty() {
        out.push_str("Container chain: ");
        out.push_str(
            &signature
                .container_chain
                .iter()
                .map(|container| format!("`{container}`"))
                .collect::<Vec<_>>()
                .join(" → "),
        );
        out.push_str("\n\n");
    }
    render_fenced(out, None, &signature.text);
}

fn render_relations_section(out: &mut String, units: &[&EvidenceUnit]) {
    let relations: Vec<_> = units
        .iter()
        .filter_map(|unit| match &unit.payload {
            EvidencePayload::Relation(relation) => Some((*unit, relation)),
            _ => None,
        })
        .collect();
    if relations.is_empty() {
        return;
    }

    out.push_str("## Relations\n\n");
    for (unit, relation) in relations {
        render_relation(out, unit, relation);
    }
    out.push('\n');
}

fn render_relation(out: &mut String, unit: &EvidenceUnit, relation: &RelationEvidence) {
    let marker = if relation.resolved { "" } else { "~" };
    out.push_str(&format!(
        "- `{}` {}{} `{}` -> `{}`\n",
        unit.id,
        marker,
        relation.edge.as_str(),
        endpoint_label(&relation.from),
        endpoint_label(&relation.to)
    ));
}

fn endpoint_label(endpoint: &RelationEndpoint) -> String {
    format!("{} at {}:{}", endpoint.symbol, endpoint.path, endpoint.line)
}

fn render_git_facts_section(out: &mut String, units: &[&EvidenceUnit]) {
    let facts: Vec<_> = units
        .iter()
        .filter_map(|unit| match &unit.payload {
            EvidencePayload::GitFact(fact) => Some((*unit, fact)),
            _ => None,
        })
        .collect();
    if facts.is_empty() {
        return;
    }

    out.push_str("## Git facts\n\n");
    for (unit, fact) in facts {
        render_git_fact(out, unit, fact);
    }
}

fn render_git_fact(out: &mut String, unit: &EvidenceUnit, fact: &GitFactEvidence) {
    let mut heading = format!("### {} {} `{}`", unit.id, fact.fact.as_str(), fact.ref_);
    if let Some(path) = &fact.path {
        heading.push_str(&format!(" `{path}`"));
    }
    if let Some(range) = &fact.line_range {
        heading.push_str(&format!(" lines {}-{}", range.start_line, range.end_line));
    }
    out.push_str(&heading);
    out.push_str("\n\n");
    render_fenced(out, Some("text"), &fact.text);
}

fn render_search_traces_section(out: &mut String, units: &[&EvidenceUnit]) {
    let traces: Vec<_> = units
        .iter()
        .filter_map(|unit| match &unit.payload {
            EvidencePayload::SearchTrace(trace) => Some((*unit, trace)),
            _ => None,
        })
        .collect();
    if traces.is_empty() {
        return;
    }

    out.push_str("## Search traces\n\n");
    for (unit, trace) in traces {
        render_search_trace(out, unit, trace);
    }
    out.push('\n');
}

fn render_search_trace(out: &mut String, unit: &EvidenceUnit, trace: &SearchTraceEvidence) {
    let kept = if trace.kept_ids.is_empty() {
        "none".to_string()
    } else {
        trace.kept_ids.join(", ")
    };
    out.push_str(&format!(
        "- `{}` {} query `{}`: hits={}, kept=[{}], lane_status=`{}`\n",
        unit.id,
        trace.lane.as_str(),
        trace.query,
        trace.hit_count,
        kept,
        trace.lane_status
    ));
}

fn render_coverage_manifest_section(out: &mut String, units: &[&EvidenceUnit], degraded: bool) {
    let omissions: Vec<_> = units
        .iter()
        .filter_map(|unit| match &unit.payload {
            EvidencePayload::Omission(omission) => Some((*unit, omission)),
            _ => None,
        })
        .collect();
    if omissions.is_empty() {
        return;
    }

    out.push_str("## Coverage manifest\n\n");
    for (unit, omission) in omissions {
        let accounting = if degraded && is_failed_snippet_omission(omission) {
            " [read_failed: 0 lines]"
        } else {
            ""
        };
        out.push_str(&format!(
            "- `{}` {}: {}: {}{}\n",
            unit.id,
            omission.why.as_str(),
            omission.what,
            omission.detail,
            accounting,
        ));
    }
    out.push('\n');
}

fn render_section_sizes(out: &mut String, units: &[&EvidenceUnit], degraded: bool) {
    let sections = [
        (
            "includes",
            section_bytes_with_mode(units, degraded, |out, units, _| {
                render_include_section(out, units)
            }),
        ),
        (
            "request_interpretation",
            section_bytes_with_mode(units, degraded, |out, units, degraded| {
                render_interpretation_section(out, units, degraded)
            }),
        ),
        (
            "code",
            section_bytes_with_mode(units, degraded, |out, units, degraded| {
                render_code_section(out, units, None, degraded)
            }),
        ),
        (
            "relations",
            section_bytes_with_mode(units, degraded, |out, units, _| {
                render_relations_section(out, units)
            }),
        ),
        (
            "git_facts",
            section_bytes_with_mode(units, degraded, |out, units, _| {
                render_git_facts_section(out, units)
            }),
        ),
        (
            "search_traces",
            section_bytes_with_mode(units, degraded, |out, units, _| {
                render_search_traces_section(out, units)
            }),
        ),
        (
            "coverage_manifest",
            section_bytes_with_mode(units, degraded, |out, units, degraded| {
                render_coverage_manifest_section(out, units, degraded)
            }),
        ),
    ];

    out.push_str("## Section sizes\n\n");
    for (name, bytes) in sections {
        out.push_str(&format!(
            "- `{name}`: {bytes} bytes (~{} tokens)\n",
            estimate_tokens_from_bytes(bytes)
        ));
    }
    out.push('\n');
}

fn section_bytes_with_mode<F>(units: &[&EvidenceUnit], degraded: bool, render: F) -> usize
where
    F: FnOnce(&mut String, &[&EvidenceUnit], bool),
{
    let mut section = String::new();
    render(&mut section, units, degraded);
    section.len()
}

fn estimate_tokens_from_bytes(bytes: usize) -> usize {
    bytes.div_ceil(4)
}

fn render_superseded_index(
    out: &mut String,
    units: &[EvidenceUnit],
    replacements: &BTreeMap<String, Vec<String>>,
) {
    out.push_str("## SUPERSEDED\n\n");
    if replacements.is_empty() {
        out.push_str("- None\n\n");
        return;
    }

    let by_id: BTreeMap<&str, &EvidenceUnit> =
        units.iter().map(|unit| (unit.id.as_str(), unit)).collect();
    for (old_id, replacement_ids) in replacements {
        let replacement = replacement_ids
            .iter()
            .filter_map(|id| by_id.get(id.as_str()).copied())
            .next();
        let summary = match (by_id.get(old_id.as_str()).copied(), replacement) {
            (Some(old), Some(new)) => change_summary(old, new),
            _ => "replacement recorded".to_string(),
        };
        let replacement_text = replacement_ids
            .iter()
            .map(|id| format!("`{id}`"))
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!(
            "- `{old_id}` replaced by {replacement_text}: {summary}\n"
        ));
    }
    out.push('\n');
}

fn render_delta_digest(
    out: &mut String,
    watermark: usize,
    added: &[String],
    superseded: &[String],
) {
    out.push_str("## Delta Digest\n\n");
    if watermark == 0 {
        out.push_str("- Previous watermark: start\n");
    } else {
        out.push_str(&format!("- Previous watermark: ev-{watermark}\n"));
    }
    out.push_str(&format!("- Added ids: {}\n", render_id_list(added)));
    out.push_str(&format!(
        "- Superseded ids: {}\n\n",
        render_id_list(superseded)
    ));
}

fn change_summary(old: &EvidenceUnit, new: &EvidenceUnit) -> String {
    if old.kind() != new.kind() {
        return format!("kind changed from {} to {}", old.kind(), new.kind());
    }
    match (&old.payload, &new.payload) {
        (EvidencePayload::Include(old), EvidencePayload::Include(new)) => format!(
            "include {} ({} bytes) -> {} ({} bytes)",
            old.path, old.bytes, new.path, new.bytes
        ),
        (EvidencePayload::Snippet(old), EvidencePayload::Snippet(new)) => format!(
            "snippet {}:{}-{} -> {}:{}-{}",
            old.path, old.start_line, old.end_line, new.path, new.start_line, new.end_line
        ),
        (EvidencePayload::Signature(old), EvidencePayload::Signature(new)) => format!(
            "signature {} at {}:{}-{} -> {} at {}:{}-{}",
            old.symbol,
            old.path,
            old.start_line,
            old.end_line,
            new.symbol,
            new.path,
            new.start_line,
            new.end_line
        ),
        (EvidencePayload::Relation(old), EvidencePayload::Relation(new)) => format!(
            "relation {} {} -> {}",
            old.edge.as_str(),
            endpoint_label(&old.from),
            endpoint_label(&new.to)
        ),
        (EvidencePayload::GitFact(old), EvidencePayload::GitFact(new)) => format!(
            "git fact {} `{}` -> `{}`",
            old.fact.as_str(),
            old.ref_,
            new.ref_
        ),
        (EvidencePayload::SearchTrace(old), EvidencePayload::SearchTrace(new)) => format!(
            "search trace `{}` hits {} -> {}",
            old.query, old.hit_count, new.hit_count
        ),
        (EvidencePayload::Omission(old), EvidencePayload::Omission(new)) => {
            format!("omission {} -> {}", old.why.as_str(), new.why.as_str())
        }
        (EvidencePayload::Interpretation(_), EvidencePayload::Interpretation(_)) => {
            "interpretation replaced".to_string()
        }
        _ => "replacement recorded".to_string(),
    }
}

fn render_footer(
    out: &mut String,
    units: &[&EvidenceUnit],
    provenance: Option<EvidencePackageProvenance<'_>>,
) {
    let head = provenance
        .map(|value| short_git_head(value.evidence_head_sha))
        .or_else(|| {
            units
                .iter()
                .min_by_key(|unit| id_sort_key(unit))
                .map(|unit| short_git_head(&unit.gathered_at_git_head))
        })
        .unwrap_or("unknown");
    out.push_str("---\n");
    out.push_str(&format!(
        "Evidence above is pinned to commit {head}; describe it as that snapshot if the live tree has moved.\n\n"
    ));
}

fn short_git_head(head: &str) -> &str {
    if head.len() <= 12 {
        head
    } else {
        &head[..12]
    }
}

pub fn line_numbered_text(text: &str, start_line: u32) -> String {
    let mut out = String::new();
    for (line_index, segment) in text.split_inclusive('\n').enumerate() {
        let line = segment.strip_suffix('\n').unwrap_or(segment);
        let next_line = start_line + line_index as u32;
        out.push_str(&format!("{next_line}: {line}"));
        if segment.ends_with('\n') {
            out.push('\n');
        }
    }
    if !text.is_empty() && !text.ends_with('\n') && !out.ends_with('\n') {
        return out;
    }
    out
}

fn render_fenced(out: &mut String, lang: Option<&str>, text: &str) {
    let fence = fence_for(text);
    out.push_str(&fence);
    if let Some(lang) = lang {
        out.push_str(lang);
    }
    out.push('\n');
    out.push_str(text);
    if !text.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(&fence);
    out.push_str("\n\n");
}

fn fence_for(text: &str) -> String {
    let mut longest = 0usize;
    let mut run = 0usize;
    for ch in text.chars() {
        if ch == '`' {
            run += 1;
            longest = longest.max(run);
        } else {
            run = 0;
        }
    }
    "`".repeat(3.max(longest + 1))
}

fn render_id_list(ids: &[String]) -> String {
    if ids.is_empty() {
        "none".to_string()
    } else {
        ids.iter()
            .map(|id| format!("`{id}`"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

fn code_sort_key(unit: &EvidenceUnit) -> (&str, &str, u32, u8, (usize, &str)) {
    (
        code_repo(unit),
        code_path(unit),
        code_start_line(unit),
        code_kind_order(unit),
        id_sort_key(unit),
    )
}

fn code_repo(unit: &EvidenceUnit) -> &str {
    unit.source
        .args
        .get("repo")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
}

fn code_path(unit: &EvidenceUnit) -> &str {
    match &unit.payload {
        EvidencePayload::Snippet(snippet) => &snippet.path,
        EvidencePayload::Signature(signature) => &signature.path,
        _ => "",
    }
}

fn code_start_line(unit: &EvidenceUnit) -> u32 {
    match &unit.payload {
        EvidencePayload::Snippet(snippet) => snippet.start_line,
        EvidencePayload::Signature(signature) => signature.start_line,
        _ => u32::MAX,
    }
}

fn code_kind_order(unit: &EvidenceUnit) -> u8 {
    match &unit.payload {
        EvidencePayload::Snippet(_) => 0,
        EvidencePayload::Signature(_) => 1,
        _ => 2,
    }
}

fn sorted_units(units: &[EvidenceUnit]) -> Vec<&EvidenceUnit> {
    let mut sorted: Vec<_> = units
        .iter()
        .filter(|unit| !matches!(unit.payload, EvidencePayload::ImageInclude(_)))
        .collect();
    sorted.sort_by(|a, b| id_sort_key(a).cmp(&id_sort_key(b)));
    sorted
}

fn id_sort_key(unit: &EvidenceUnit) -> (usize, &str) {
    (id_number(&unit.id).unwrap_or(usize::MAX), unit.id.as_str())
}

fn id_number(id: &str) -> Option<usize> {
    id.strip_prefix("ev-")
        .and_then(|ordinal| ordinal.parse().ok())
}

fn superseded_ids(units: &[EvidenceUnit]) -> BTreeSet<&str> {
    units
        .iter()
        .flat_map(|unit| unit.supersedes.iter().map(String::as_str))
        .collect()
}

fn replacement_index(units: &[EvidenceUnit]) -> BTreeMap<String, Vec<String>> {
    let mut index: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for unit in sorted_units(units) {
        for old_id in &unit.supersedes {
            index
                .entry(old_id.clone())
                .or_default()
                .push(unit.id.clone());
        }
    }
    index
}

fn ids_after_watermark(units: &[EvidenceUnit], watermark: usize) -> Vec<String> {
    sorted_units(units)
        .into_iter()
        .filter(|unit| id_number(&unit.id).unwrap_or(0) > watermark)
        .map(|unit| unit.id.clone())
        .collect()
}

fn superseded_since_watermark(units: &[EvidenceUnit], watermark: usize) -> Vec<String> {
    let mut ids = BTreeSet::new();
    for unit in sorted_units(units) {
        if id_number(&unit.id).unwrap_or(0) > watermark {
            for old_id in &unit.supersedes {
                ids.insert(old_id.clone());
            }
        }
    }
    ids.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::types::{
        EvidencePayload, EvidenceSource, EvidenceUnit, EvidenceUnitDraft, GitFactEvidence,
        GitFactKind, InterpretationEvidence, LineRange, OmissionEvidence, OmissionWhy,
        RelationEdge, RelationEndpoint, RelationEvidence, SearchLane, SearchTraceEvidence,
        SignatureEvidence, SnippetEvidence,
    };
    use serde_json::json;

    fn source(tool: &str, args: serde_json::Value) -> EvidenceSource {
        EvidenceSource {
            tool: tool.to_string(),
            args,
        }
    }

    fn unit(
        id: &str,
        payload: EvidencePayload,
        source: EvidenceSource,
        supersedes: Vec<&str>,
    ) -> EvidenceUnit {
        EvidenceUnit {
            id: id.to_string(),
            payload,
            source,
            gathered_at_git_head: "abc123".to_string(),
            supersedes: supersedes.into_iter().map(str::to_string).collect(),
        }
    }

    fn golden_units() -> Vec<EvidenceUnit> {
        vec![
            unit(
                "ev-1",
                EvidencePayload::Interpretation(InterpretationEvidence {
                    request_as_understood: "Find how configuration is loaded.".to_string(),
                    scope_resolved: vec!["crates/app".to_string(), "Cargo.toml".to_string()],
                }),
                source("prompt", json!({ "request": "config load" })),
                vec![],
            ),
            unit(
                "ev-2",
                EvidencePayload::Snippet(SnippetEvidence {
                    path: "crates/app/src/lib.rs".to_string(),
                    lang: "rust".to_string(),
                    start_line: 10,
                    end_line: 12,
                    content_sha256: "sha-old".to_string(),
                    text: "pub fn load_config() {\n    parse_config();\n}\n".to_string(),
                    file_total_lines: 0,
                    complete: None,
                    truncated: false,
                    omitted_line_ranges: Vec::new(),
                    source_sha256: None,
                }),
                source("read", json!({ "filePath": "crates/app/src/lib.rs", "startLine": 10, "endLine": 12 })),
                vec![],
            ),
            unit(
                "ev-3",
                EvidencePayload::Signature(SignatureEvidence {
                    symbol: "parse_config".to_string(),
                    symbol_kind: "function".to_string(),
                    path: "crates/app/src/lib.rs".to_string(),
                    start_line: 40,
                    end_line: 42,
                    container_chain: vec!["config".to_string()],
                    text: "fn parse_config(input: &str) -> Config".to_string(),
                }),
                source("aft_zoom", json!({ "symbol": "parse_config" })),
                vec![],
            ),
            unit(
                "ev-4",
                EvidencePayload::Relation(RelationEvidence {
                    edge: RelationEdge::Calls,
                    from: RelationEndpoint {
                        symbol: "load_config".to_string(),
                        path: "crates/app/src/lib.rs".to_string(),
                        line: 11,
                    },
                    to: RelationEndpoint {
                        symbol: "parse_config".to_string(),
                        path: "crates/app/src/lib.rs".to_string(),
                        line: 40,
                    },
                    resolved: true,
                }),
                source("aft_callgraph", json!({ "symbol": "load_config" })),
                vec![],
            ),
            unit(
                "ev-5",
                EvidencePayload::GitFact(GitFactEvidence {
                    fact: GitFactKind::Commit,
                    ref_: "HEAD".to_string(),
                    path: Some("crates/app/src/lib.rs".to_string()),
                    line_range: Some(LineRange {
                        start_line: 10,
                        end_line: 12,
                    }),
                    text: "abc123 Add config loader\n".to_string(),
                }),
                source("git", json!({ "args": ["log", "-1"] })),
                vec![],
            ),
            unit(
                "ev-6",
                EvidencePayload::SearchTrace(SearchTraceEvidence {
                    query: "load config".to_string(),
                    lane: SearchLane::Semantic,
                    hit_count: 3,
                    kept_ids: vec!["ev-2".to_string(), "ev-3".to_string()],
                    lane_status: "semantic:ready".to_string(),
                }),
                source("aft_search", json!({ "query": "load config" })),
                vec![],
            ),
            unit(
                "ev-7",
                EvidencePayload::Omission(OmissionEvidence {
                    what: "integration tests".to_string(),
                    why: OmissionWhy::Budget,
                    detail: "Token budget reserved for implementation paths.".to_string(),
                }),
                source("gatherer", json!({ "budgetRemaining": 0 })),
                vec![],
            ),
            unit(
                "ev-8",
                EvidencePayload::Snippet(SnippetEvidence {
                    path: "crates/app/src/main.rs".to_string(),
                    lang: "rust".to_string(),
                    start_line: 3,
                    end_line: 5,
                    content_sha256: "sha-main".to_string(),
                    text: "fn main() {\n    app::load_config();\n}\n".to_string(),
                    file_total_lines: 0,
                    complete: None,
                    truncated: false,
                    omitted_line_ranges: Vec::new(),
                    source_sha256: None,
                }),
                source("read", json!({ "filePath": "crates/app/src/main.rs", "startLine": 3, "endLine": 5 })),
                vec![],
            ),
            unit(
                "ev-9",
                EvidencePayload::Signature(SignatureEvidence {
                    symbol: "main".to_string(),
                    symbol_kind: "function".to_string(),
                    path: "crates/app/src/main.rs".to_string(),
                    start_line: 3,
                    end_line: 6,
                    container_chain: Vec::new(),
                    text: "fn main()".to_string(),
                }),
                source("aft_outline", json!({ "target": "crates/app/src/main.rs" })),
                vec![],
            ),
            unit(
                "ev-10",
                EvidencePayload::Relation(RelationEvidence {
                    edge: RelationEdge::Imports,
                    from: RelationEndpoint {
                        symbol: "main".to_string(),
                        path: "crates/app/src/main.rs".to_string(),
                        line: 4,
                    },
                    to: RelationEndpoint {
                        symbol: "app".to_string(),
                        path: "crates/app/src/lib.rs".to_string(),
                        line: 1,
                    },
                    resolved: false,
                }),
                source("aft_callgraph", json!({ "symbol": "main" })),
                vec![],
            ),
            unit(
                "ev-11",
                EvidencePayload::GitFact(GitFactEvidence {
                    fact: GitFactKind::Diffstat,
                    ref_: "HEAD~1..HEAD".to_string(),
                    path: None,
                    line_range: None,
                    text: " crates/app/src/lib.rs | 4 ++--\n".to_string(),
                }),
                source("git", json!({ "args": ["diff", "--stat"] })),
                vec![],
            ),
            unit(
                "ev-12",
                EvidencePayload::SearchTrace(SearchTraceEvidence {
                    query: "parse_config".to_string(),
                    lane: SearchLane::Regex,
                    hit_count: 1,
                    kept_ids: vec!["ev-3".to_string()],
                    lane_status: "regex:complete".to_string(),
                }),
                source("aft_search", json!({ "query": "parse_config", "lane": "regex" })),
                vec![],
            ),
            unit(
                "ev-13",
                EvidencePayload::Snippet(SnippetEvidence {
                    path: "crates/app/src/lib.rs".to_string(),
                    lang: "rust".to_string(),
                    start_line: 10,
                    end_line: 13,
                    content_sha256: "sha-new".to_string(),
                    text: "pub fn load_config() {\n    let raw = read_config();\n    parse_config(&raw);\n}\n".to_string(),
                    file_total_lines: 0,
                    complete: None,
                    truncated: false,
                    omitted_line_ranges: Vec::new(),
                    source_sha256: None,
                }),
                source("read", json!({ "filePath": "crates/app/src/lib.rs", "startLine": 10, "endLine": 13 })),
                vec!["ev-2"],
            ),
        ]
    }

    #[test]
    fn renders_golden_package() {
        let expected = include_str!("fixtures/evidence_package_golden.md")
            .replacen(
                "### ev-2 `crates/app/src/lib.rs`:10-12\n\n```rust\n10: pub fn load_config() {\n11:     parse_config();\n12: }\n```\n\n",
                "",
                1,
            )
            .replacen(
                "### ev-13 `crates/app/src/lib.rs`:10-13",
                "### File `crates/app/src/lib.rs`\n\n#### ev-13 lines 10-13",
                1,
            )
            .replacen(
                "### ev-8 `crates/app/src/main.rs`:3-5",
                "### File `crates/app/src/main.rs`\n\n#### ev-8 lines 3-5",
                1,
            );
        assert_eq!(render_package(&golden_units()), expected);
        assert_eq!(
            render_package_with_root(&golden_units(), Path::new("/repo")),
            expected,
            "a fully successful package remains byte-stable when root-aware rendering is enabled",
        );
    }

    #[test]
    fn render_is_order_insensitive_within_increment() {
        let units = golden_units();
        let mut shuffled = units.clone();
        shuffled.reverse();
        assert_eq!(render_package(&units), render_package(&shuffled));
    }

    #[test]
    fn current_package_drops_superseded_bodies() {
        let rendered = render_package(&golden_units());
        assert!(!rendered.contains("#### ev-2 lines 10-12"));
        assert!(rendered.contains("#### ev-13 lines 10-13"));
    }

    #[test]
    fn member_increment_renders_only_new_units_and_names_what_they_supersede() {
        let units = golden_units();
        let parts = render_member_increment_parts(&units, 12, 13, None);
        assert!(
            parts.package.starts_with("### Increment through ev-13\n\n"),
            "{}",
            parts.package
        );
        assert!(parts.package.contains(
            "- `ev-13` supersedes `ev-2`; the earlier `ev-2` section above is no longer in force"
        ));
        assert!(parts.package.contains("#### ev-13 lines 10-13"));
        assert!(!parts.package.contains("Find how configuration is loaded."));
        assert!(!parts.package.contains("parse_config(input"));
        assert!(parts
            .correction_digest
            .contains("`ev-2` replaced by `ev-13`"));
        assert!(parts.correction_digest.contains("- Added ids: `ev-13`"));

        let nothing_new = render_member_increment_parts(&units, 13, 13, None);
        assert!(nothing_new.package.is_empty());
        assert!(nothing_new
            .correction_digest
            .contains("## SUPERSEDED\n\n- None"));
    }

    #[test]
    fn member_view_drops_superseded_body_and_reports_delta() {
        let units = golden_units();
        let parts = render_member_view_parts(&units, 12);
        let rendered = format!("{}\n{}", parts.correction_digest, parts.package);
        let snapshot = rendered
            .split("## Current Snapshot")
            .nth(1)
            .expect("snapshot section");
        assert!(parts.correction_digest.contains("## SUPERSEDED"));
        assert!(parts.correction_digest.contains("## Delta Digest"));
        assert!(!parts.package.contains("## Delta Digest"));
        assert!(rendered.contains("`ev-2` replaced by `ev-13`"));
        assert!(rendered.contains("- Added ids: `ev-13`"));
        assert!(rendered.contains("- Superseded ids: `ev-2`"));
        assert!(!snapshot.contains("#### ev-2 lines 10-12"));
        assert!(snapshot.contains("#### ev-13 lines 10-13"));
        assert!(!snapshot.contains("Source:"));
        assert!(!snapshot.contains("<a id="));
    }

    #[test]
    fn package_header_contains_manifest_and_sizes_without_code_body() {
        let rendered = render_package_header_for_path(&golden_units(), None, None);
        assert!(
            rendered.contains("evidence units gathered at abc123\n"),
            "{rendered}"
        );
        assert!(rendered.contains("## What this package covers"));
        assert!(rendered.contains("## Coverage manifest"));
        assert!(rendered.contains("## Section sizes"));
        assert!(rendered.contains("`code`"));
        // The heading and the label are not the feature. Deleting the render call
        // inside section_bytes_with_mode leaves every section measuring a fresh
        // empty String, so all seven rows report `0 bytes (~0 tokens)` over real
        // evidence while those two assertions still pass. Read the
        // number.
        let code_row = rendered
            .lines()
            .find(|line| line.starts_with("- `code`:"))
            .expect("the code section reports a size row");
        let measured: usize = code_row
            .trim_start_matches("- `code`:")
            .split_whitespace()
            .next()
            .and_then(|value| value.parse().ok())
            .expect("the size row leads with a byte count");
        assert!(
            measured > 100,
            "the code section of a package carrying real snippets must measure its own bytes, got {measured} in {code_row:?}"
        );
        // Independent arithmetic, not a second call to the measurement under test:
        // a row whose estimate does not follow its own byte count is reporting two
        // different packages.
        assert!(
            code_row.contains(&format!("(~{} tokens)", measured.div_ceil(4))),
            "the token estimate must follow the measured bytes: {code_row:?}"
        );
        assert!(!rendered.contains("## Code\n"));
        // The path to the on-disk package is appended by the reply-assembly layer,
        // never baked into rendered bytes.
        assert!(!rendered.contains("Full package:"));
    }

    #[test]
    fn explicit_provenance_pins_the_consult_head_and_mixed_snapshot_warning() {
        let rendered = render_package_header_with_root_and_provenance(
            &golden_units(),
            Path::new("/repo"),
            EvidencePackageProvenance {
                evidence_head_sha: "0123456789abcdef0123456789abcdef01234567",
                mixed_snapshot: Some(
                    "pinned checkout failed; evidence reads used live HEAD fedcba987654",
                ),
                gather_failed: false,
            },
        );
        assert!(
            rendered.contains("evidence units gathered at 0123456789ab\n"),
            "{rendered}"
        );
        assert!(rendered.contains(
            "MIXED SNAPSHOT: pinned checkout failed; evidence reads used live HEAD fedcba987654"
        ));
        assert!(!rendered.contains("gathered at abc123"));
    }

    /// The snapshot names frozen includes and gathered units apart. A consult
    /// whose every gather attempt failed reviewed its includes alone, and the
    /// header must not read "evidence gathered" over them (a live spec campaign's
    /// report did, over 43 included files and no gather).
    #[test]
    fn snapshot_names_included_files_apart_from_a_gather_that_never_succeeded() {
        let include_only = vec![EvidenceUnit {
            id: "ev-1".to_string(),
            payload: EvidencePayload::Include(IncludeEvidence {
                path: "docs/frozen.md".to_string(),
                sha256: "0".repeat(64),
                bytes: 6,
                text: "frozen".to_string(),
                truncated: false,
                placed_bytes: None,
            }),
            source: EvidenceSource {
                tool: "include".to_string(),
                args: serde_json::Value::Null,
            },
            gathered_at_git_head: "333333333333aaaa".to_string(),
            supersedes: Vec::new(),
        }];
        let count = include_only.len();
        let rendered = render_package_header_with_root_and_provenance(
            &include_only,
            Path::new("/repo"),
            EvidencePackageProvenance {
                evidence_head_sha: "333333333333aaaa",
                mixed_snapshot: None,
                gather_failed: true,
            },
        );
        assert!(
            rendered.contains(&format!(
                "## Evidence snapshot\n\n{count} included files frozen at 333333333333\ngather: none succeeded\n"
            )),
            "{rendered}"
        );
        assert!(!rendered.contains("gathered at"), "{rendered}");
    }

    #[test]
    fn cited_paths_include_file_bearing_evidence_only() {
        let paths = cited_paths(&golden_units());
        assert!(paths.contains("crates/app/src/lib.rs"));
        assert!(paths.contains("crates/app"));
        assert!(paths.contains("Cargo.toml"));
        assert!(!paths.contains("parse_config"));
    }

    #[test]
    fn include_units_render_whole_with_digest_and_byte_header() {
        let text = "first ruling\nsecond ruling\n";
        let package = render_package(&[unit(
            "ev-1",
            EvidencePayload::Include(IncludeEvidence {
                path: "docs/rulings.md".to_string(),
                sha256: "abc123".to_string(),
                bytes: text.len() as u64,
                text: text.to_string(),
                truncated: false,
                placed_bytes: Some(text.len() as u64),
            }),
            source("evidence.include", json!({ "path": "docs/rulings.md" })),
            vec![],
        )]);

        assert!(package.contains(&format!(
            "### ev-1 include `docs/rulings.md` | sha256 `abc123` | bytes: {} | placed: whole",
            text.len()
        )));
        assert!(
            package.contains(text),
            "the include body must be rendered byte-complete: {package}"
        );
        assert!(!package.contains("TRUNCATED INCLUDE"));
    }

    #[test]
    fn ranged_include_labels_file_identity_separately_from_excerpt() {
        let excerpt = "2: first selected line\n... lines 3-6 omitted ...\n7: last selected line\n";
        let package = render_package(&[unit(
            "ev-1",
            EvidencePayload::Include(IncludeEvidence {
                path: "src/module.rs".to_string(),
                sha256: "excerpt-digest".to_string(),
                bytes: excerpt.len() as u64,
                text: excerpt.to_string(),
                truncated: false,
                placed_bytes: Some(excerpt.len() as u64),
            }),
            source(
                "evidence.include",
                json!({
                    "path": "src/module.rs",
                    "fileSha256": "full-file-digest",
                    "fileBytes": 4096,
                    "selection": {
                        "excerpt": true,
                        "ranges": [[2, 2], [7, 7]],
                        "totalLines": 9
                    }
                }),
            ),
            vec![],
        )]);

        assert!(package.contains(
            "### ev-1 include `src/module.rs` | file sha256 `full-file-digest` | file bytes: 4096 | placed: excerpt (lines 2-2, 7-7 of 9)"
        ));
        assert!(package.contains(&format!(
            "excerpt sha256 `excerpt-digest` | excerpt bytes: {}",
            excerpt.len()
        )));
        assert_eq!(
            package
                .matches("For excerpts, file sha256 and bytes identify the full frozen file")
                .count(),
            1
        );
    }

    #[test]
    fn truncated_include_units_are_loud_and_report_placed_bytes() {
        let package = render_package(&[unit(
            "ev-1",
            EvidencePayload::Include(IncludeEvidence {
                path: "docs/rulings.md".to_string(),
                sha256: "abc123".to_string(),
                bytes: 100,
                text: "partial".to_string(),
                truncated: true,
                placed_bytes: Some(7),
            }),
            source("evidence.include", json!({ "path": "docs/rulings.md" })),
            vec![],
        )]);

        assert!(package.contains("placed: truncated (7 bytes placed)"));
        assert!(package.contains("TRUNCATED INCLUDE: truncated: true; placed 7 of 100 bytes"));
        assert!(package.contains("partial"));
    }

    #[test]
    fn three_snippets_from_one_file_render_in_one_file_block() {
        let snippet = |id: &str, start_line: u32| {
            unit(
                id,
                EvidencePayload::Snippet(SnippetEvidence {
                    path: "src/three.rs".to_string(),
                    lang: "rust".to_string(),
                    start_line,
                    end_line: start_line + 1,
                    content_sha256: format!("sha-{id}"),
                    text: format!("line {start_line}\nline {}\n", start_line + 1),
                    file_total_lines: 100,
                    complete: Some(false),
                    truncated: false,
                    omitted_line_ranges: Vec::new(),
                    source_sha256: None,
                }),
                source(
                    "read",
                    json!({
                        "filePath": "src/three.rs",
                        "startLine": start_line,
                        "endLine": start_line + 1,
                    }),
                ),
                vec![],
            )
        };
        let units = vec![
            snippet("ev-3", 70),
            snippet("ev-1", 10),
            snippet("ev-2", 40),
        ];

        let rendered = render_package(&units);

        assert_eq!(rendered.matches("### File `src/three.rs`").count(), 1);
        assert_eq!(rendered.matches("`src/three.rs`").count(), 1);
        let first = rendered.find("#### ev-1 lines 10-11").unwrap();
        let second = rendered.find("#### ev-2 lines 40-41").unwrap();
        let third = rendered.find("#### ev-3 lines 70-71").unwrap();
        assert!(first < second && second < third, "{rendered}");
    }

    /// Two repositories can share a path (`src/lib.rs` in a sibling checkout). The
    /// grouping key carries the repo so those snippets never fold into one block
    /// and the panel never reads a sibling's code under the consult project's name.
    #[test]
    fn same_path_in_two_repos_renders_as_two_file_blocks() {
        let snippet = |id: &str, repo: Option<&str>, start_line: u32| {
            let mut args = json!({
                "filePath": "src/lib.rs",
                "startLine": start_line,
                "endLine": start_line + 1,
            });
            if let Some(repo) = repo {
                args["repo"] = json!(repo);
            }
            unit(
                id,
                EvidencePayload::Snippet(SnippetEvidence {
                    path: "src/lib.rs".to_string(),
                    lang: "rust".to_string(),
                    start_line,
                    end_line: start_line + 1,
                    content_sha256: format!("sha-{id}"),
                    text: format!("line {start_line}\n"),
                    file_total_lines: 100,
                    complete: Some(false),
                    truncated: false,
                    omitted_line_ranges: Vec::new(),
                    source_sha256: None,
                }),
                source("read", args),
                vec![],
            )
        };
        let units = vec![
            snippet("ev-a", Some("aft"), 10),
            snippet("ev-b", None, 10),
            snippet("ev-c", Some("aft"), 40),
        ];

        let rendered = render_package(&units);

        assert_eq!(
            rendered.matches("### File `aft:src/lib.rs`").count(),
            1,
            "{rendered}"
        );
        assert_eq!(
            rendered.matches("### File `src/lib.rs`").count(),
            1,
            "{rendered}"
        );
        let aft_block = rendered.find("### File `aft:src/lib.rs`").unwrap();
        let own_block = rendered.find("### File `src/lib.rs`").unwrap();
        let ev_c = rendered.find("#### ev-c lines 40-41").unwrap();
        assert!(
            ev_c > aft_block && (own_block < aft_block || ev_c < own_block),
            "ev-c must sit inside the aft block, not the consult project's: {rendered}"
        );
    }

    #[test]
    fn snippet_render_starts_line_numbers_at_start_line() {
        let rendered = render_package(&[unit(
            "ev-2",
            EvidencePayload::Snippet(SnippetEvidence {
                path: "src/lib.rs".to_string(),
                lang: "rust".to_string(),
                start_line: 20,
                end_line: 22,
                content_sha256: "sha-snippet".to_string(),
                text: "first\n\nthird\n".to_string(),
                file_total_lines: 0,
                complete: None,
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            source(
                "read",
                json!({ "filePath": "src/lib.rs", "startLine": 20, "endLine": 22 }),
            ),
            vec![],
        )]);

        assert!(
            rendered.contains("20: first\n21: \n22: third\n"),
            "{rendered}"
        );
    }

    #[test]
    fn snippet_cut_by_mechanical_limit_renders_marker_and_uncut_snippet_does_not() {
        let cut: EvidenceUnit = serde_json::from_value(json!({
            "id": "ev-1",
            "kind": "snippet",
            "path": "src/lib.rs",
            "lang": "rust",
            "startLine": 1,
            "endLine": 6,
            "fileTotalLines": 10,
            "complete": false,
            "truncated": true,
            "omittedLineRanges": [{ "startLine": 7, "endLine": 10 }],
            "contentSha256": "cut",
            "text": "one\ntwo\nthree\nfour\nfive\nsix\n",
            "source": { "tool": "read", "args": {} },
            "gatheredAtGitHead": "abc123"
        }))
        .unwrap();
        let rendered_cut = render_package(&[cut]);
        assert!(rendered_cut.contains("[TRUNCATED: lines 7-10 omitted, 4 more entries in file]"));
        assert!(rendered_cut.contains("10 total lines"));

        let complete: EvidenceUnit = serde_json::from_value(json!({
            "id": "ev-1",
            "kind": "snippet",
            "path": "src/lib.rs",
            "lang": "rust",
            "startLine": 1,
            "endLine": 2,
            "fileTotalLines": 2,
            "complete": true,
            "contentSha256": "whole",
            "text": "one\ntwo\n",
            "source": { "tool": "read", "args": {} },
            "gatheredAtGitHead": "abc123"
        }))
        .unwrap();
        let rendered_complete = render_package(&[complete]);
        assert!(rendered_complete.contains("[END OF FILE: complete, 2 total lines]"));
        assert!(!rendered_complete.contains("[TRUNCATED:"));
    }

    #[test]
    fn trailing_newline_full_file_snippet_renders_complete_extent() {
        let text: String = (1..=41).map(|line| format!("line {line}\n")).collect();
        assert_eq!(text.lines().count(), 41, "fixture ends with a newline");
        let rendered = render_package(&[unit(
            "ev-1",
            EvidencePayload::Snippet(SnippetEvidence {
                path: "src/lib.rs".to_string(),
                lang: "rust".to_string(),
                start_line: 1,
                end_line: 41,
                content_sha256: "trailing-newline".to_string(),
                text,
                file_total_lines: 41,
                complete: Some(true),
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            source("read", json!({ "filePath": "src/lib.rs" })),
            vec![],
        )]);

        assert!(
            rendered.contains("**Extent: COMPLETE — entire file, 41 total lines.**"),
            "{rendered}"
        );
        assert!(!rendered.contains("**Extent: INCOMPLETE"), "{rendered}");
    }

    #[test]
    fn legacy_snippet_without_completeness_renders_unverified_extent() {
        let legacy: EvidenceUnit = serde_json::from_value(json!({
            "id": "ev-1",
            "kind": "snippet",
            "path": "src/lib.rs",
            "lang": "rust",
            "startLine": 4,
            "endLine": 5,
            "fileTotalLines": 20,
            "contentSha256": "legacy",
            "text": "four\nfive\n",
            "source": { "tool": "read", "args": {} },
            "gatheredAtGitHead": "abc123"
        }))
        .unwrap();
        let rendered = render_package(&[legacy]);
        assert!(rendered.contains("**Extent: UNVERIFIED"));
        assert!(rendered.contains("[UNVERIFIED EXTENT:"));
        assert!(!rendered.contains("[END OF FILE:"));
    }

    #[test]
    fn degraded_render_names_failed_root_and_removes_trust_footer() {
        use crate::evidence::store::EvidenceStore;

        let mut store = EvidenceStore::new();
        store
            .append(EvidenceUnitDraft {
                payload: EvidencePayload::Interpretation(InterpretationEvidence {
                    request_as_understood: "Find the implementation.".to_string(),
                    scope_resolved: vec!["src".to_string()],
                }),
                source: source("gather.context", json!({})),
                gathered_at_git_head: "head-degraded".to_string(),
                supersedes: Vec::new(),
            })
            .unwrap();
        for path in ["src/missing-a.rs", "src/missing-b.rs"] {
            store
                .append(EvidenceUnitDraft {
                    payload: EvidencePayload::Omission(OmissionEvidence {
                        what: format!("unresolvable snippet {path}:1-4"),
                        why: OmissionWhy::SkippedCandidate,
                        detail: "The module could not read this path from disk.".to_string(),
                    }),
                    source: source("gather.context", json!({})),
                    gathered_at_git_head: "head-degraded".to_string(),
                    supersedes: Vec::new(),
                })
                .unwrap();
        }

        let rendered = render_package_with_root(store.units(), Path::new("/wrong/root"));
        assert!(
            rendered.contains("# DEGRADED EVIDENCE PACKAGE"),
            "{rendered}"
        );
        assert!(
            rendered.contains("2 of 2 snippet resolutions failed"),
            "{rendered}"
        );
        assert!(
            rendered.contains("paths resolved against `/wrong/root`"),
            "{rendered}"
        );
        assert!(
            rendered.contains("backed by failed snippet reads"),
            "{rendered}"
        );
        assert!(rendered.contains("read_failed: 0 lines"), "{rendered}");
        assert!(!rendered.contains("do NOT re-read"), "{rendered}");
        assert_eq!(
            snippet_resolution_stats(store.units()),
            SnippetResolutionStats {
                attempted: 2,
                successful: 0,
                failed: 2,
            }
        );
    }

    #[test]
    fn threshold_degradation_keeps_read_lines_per_successful_citation() {
        let successful = unit(
            "ev-2",
            EvidencePayload::Snippet(SnippetEvidence {
                path: "src/ok.rs".to_string(),
                lang: "rust".to_string(),
                start_line: 10,
                end_line: 12,
                content_sha256: "sha-ok".to_string(),
                text: "one\ntwo\nthree\n".to_string(),
                file_total_lines: 20,
                complete: None,
                truncated: false,
                omitted_line_ranges: Vec::new(),
                source_sha256: None,
            }),
            source("read", json!({"readOk": true})),
            vec![],
        );
        let failed = |id: &str, path: &str| {
            unit(
                id,
                EvidencePayload::Omission(OmissionEvidence {
                    what: format!("unresolvable snippet {path}:1-2"),
                    why: OmissionWhy::SkippedCandidate,
                    detail: "read failed".to_string(),
                }),
                source("gather.context", json!({})),
                vec![],
            )
        };
        let units = vec![successful, failed("ev-3", "a.rs"), failed("ev-4", "b.rs")];
        let rendered = render_package_with_root(&units, Path::new("/repo"));
        assert!(
            rendered.contains("2 of 3 snippet resolutions failed"),
            "{rendered}"
        );
        assert!(rendered.contains("[read_ok: 3 lines]"), "{rendered}");
        assert!(
            !rendered.contains("Everything above was read"),
            "{rendered}"
        );
    }

    #[test]
    fn contained_snippet_range_renders_once_after_store_dedup() {
        // Overlapping ranges for the same path: the gatherer pointed at
        // [23-112] and [68-84]. After the store's containment dedup, only the
        // outer unit survives, so the rendered package must contain the
        // overlapping line exactly once, not twice.
        use crate::evidence::store::EvidenceStore;

        let mut store = EvidenceStore::new();
        let outer_text: String = (23..=112).map(|n| format!("line {n}\n")).collect();
        let outer = store
            .append(EvidenceUnitDraft {
                payload: EvidencePayload::Snippet(SnippetEvidence {
                    path: "worktree-pool.md".to_string(),
                    lang: "markdown".to_string(),
                    start_line: 23,
                    end_line: 112,
                    content_sha256: "sha-outer".to_string(),
                    text: outer_text.clone(),
                    file_total_lines: 0,
                    complete: None,
                    truncated: false,
                    omitted_line_ranges: Vec::new(),
                    source_sha256: None,
                }),
                source: source(
                    "read",
                    json!({ "filePath": "worktree-pool.md", "startLine": 23, "endLine": 112 }),
                ),
                gathered_at_git_head: "head-render".to_string(),
                supersedes: Vec::new(),
            })
            .unwrap();

        // The contained range [68-84] would re-feed bytes already in the outer
        // unit; the store returns the existing id instead of appending.
        let contained = store
            .append(EvidenceUnitDraft {
                payload: EvidencePayload::Snippet(SnippetEvidence {
                    path: "worktree-pool.md".to_string(),
                    lang: "markdown".to_string(),
                    start_line: 68,
                    end_line: 84,
                    content_sha256: "sha-contained".to_string(),
                    text: (68..=84).map(|n| format!("line {n}\n")).collect(),
                    file_total_lines: 0,
                    complete: None,
                    truncated: false,
                    omitted_line_ranges: Vec::new(),
                    source_sha256: None,
                }),
                source: source(
                    "read",
                    json!({ "filePath": "worktree-pool.md", "startLine": 68, "endLine": 84 }),
                ),
                gathered_at_git_head: "head-render".to_string(),
                supersedes: Vec::new(),
            })
            .unwrap();
        assert_eq!(
            contained.id, outer.id,
            "contained range deduped to outer id"
        );

        let rendered = render_package(store.units());
        // A line from the contained range must appear exactly once.
        let marker = "68: line 68";
        let occurrences = rendered.matches(marker).count();
        assert_eq!(
            occurrences, 1,
            "contained line should render once, found {occurrences} times:\n{rendered}"
        );
    }
}
