//! The per-path comparison a settle refusal points to, written to a file.

use super::*;

pub(super) const COMPARISON_PATH_PREVIEW_LIMIT: usize = 10;

fn bounded_comparison_path(path: &str) -> String {
    let mut rendered = String::new();
    for character in path.escape_debug() {
        if rendered.len() + character.len_utf8() > 140 {
            rendered.push('…');
            break;
        }
        rendered.push(character);
    }
    rendered
}

pub fn comparison_path_summary<'a>(paths: impl IntoIterator<Item = &'a str>) -> String {
    let paths: BTreeSet<_> = paths.into_iter().collect();
    let noun = if paths.len() == 1 { "file" } else { "files" };
    let mut summary = format!("{} {noun}", paths.len());
    for path in paths.iter().take(COMPARISON_PATH_PREVIEW_LIMIT) {
        summary.push_str(&format!("\n- {}", bounded_comparison_path(path)));
    }
    if paths.len() > COMPARISON_PATH_PREVIEW_LIMIT {
        summary.push_str(&format!(
            "\nand {} more",
            paths.len() - COMPARISON_PATH_PREVIEW_LIMIT
        ));
    }
    summary
}

pub(super) fn integration_comparison_report(
    repo_path: &str,
    delivery_tip: &str,
    merged_ref: &str,
    compared_at: &str,
    delivery_base: Option<&str>,
    declared_delivery_paths: Option<&[String]>,
    detail: Option<&serde_json::Value>,
) -> Result<(IntegrationComparisonReport, PathBuf), Refusal> {
    let (_, delivery_paths) = settlement_delivery_path_set(
        repo_path,
        delivery_tip,
        compared_at,
        delivery_base,
        declared_delivery_paths,
    )?;
    let remaining = uncontained_delivery_paths(
        repo_path,
        delivery_tip,
        compared_at,
        delivery_base,
        &delivery_paths.delivery,
    )?;
    let paths: Vec<_> = delivery_paths.delivery.into_iter().collect();
    let delivery_entries = tree_entries_for_paths(repo_path, delivery_tip, &paths)?;
    let merged_entries = tree_entries_for_paths(repo_path, compared_at, &paths)?;
    let mut report = IntegrationComparisonReport {
        delivery_tip: delivery_tip.to_string(),
        merged_ref: merged_ref.to_string(),
        compared_at: compared_at.to_string(),
        matching_paths: Vec::new(),
        differing_paths: Vec::new(),
        missing_paths: Vec::new(),
        detail: detail.cloned(),
    };
    for path in paths {
        let delivery = delivery_entries.get(&path);
        let merged = merged_entries.get(&path);
        let record = IntegrationPathRecord {
            path,
            delivery: delivery.map(|entry| IntegrationTreeEntry {
                mode: entry.mode.clone(),
                kind: entry.kind.clone(),
                object: entry.object.clone(),
            }),
            merged: merged.map(|entry| IntegrationTreeEntry {
                mode: entry.mode.clone(),
                kind: entry.kind.clone(),
                object: entry.object.clone(),
            }),
        };
        // A delivery can be contained even when integration also edited the file.
        // Classify by whether applying the delivery would still alter integration's
        // tree, as verify_partial_containment does. Keep the actual tree entries
        // as evidence, not as the verdict.
        if !remaining.contains(&record.path) {
            report.matching_paths.push(record);
        } else if delivery.is_some() && merged.is_none() {
            report.missing_paths.push(record);
        } else {
            report.differing_paths.push(record);
        }
    }
    let report_path = crate::artifacts_v2::artifact_store_location()
        .join("integration-comparisons")
        .join(format!("{delivery_tip}-{merged_ref}-{compared_at}.json"));
    let bytes = serde_json::to_vec_pretty(&report)
        .map_err(|error| Refusal::new("containment_report_failed", error.to_string()))?;
    crate::private_state::write_private_atomic_attributed(
        prefrontal_core::write_ledger::Domain::Artifacts,
        "",
        &report_path,
        &bytes,
    )
    .map_err(|error| {
        Refusal::new(
            "containment_report_failed",
            format!(
                "could not save integration comparison report {}: {error}",
                report_path.display()
            ),
        )
    })?;
    Ok((report, report_path))
}

pub(super) fn integration_comparison_message(
    repo_path: &str,
    delivery_tip: &str,
    merged_ref: &str,
    compared_at: &str,
    delivery_base: Option<&str>,
    declared_delivery_paths: Option<&[String]>,
    reason: &str,
) -> Result<String, Refusal> {
    let comparison = integration_comparison_for_paths(
        repo_path,
        delivery_tip,
        merged_ref,
        compared_at,
        delivery_base,
        declared_delivery_paths,
    )?;
    Ok(format!(
        "{reason} Merge the delivery, then settle with that merge's commit or the branch that holds it. {comparison} For a conflict-resolved merge, settle listing them in merged_with_changes or left_out, with merged_ref and notes explaining why: merged_with_changes for hand-merged paths, left_out for omitted paths. {NOT_MERGED_HINT}"
    ))
}

pub(super) fn integration_comparison_for_paths(
    repo_path: &str,
    delivery_tip: &str,
    merged_ref: &str,
    compared_at: &str,
    delivery_base: Option<&str>,
    declared_delivery_paths: Option<&[String]>,
) -> Result<String, Refusal> {
    let (report, report_path) = integration_comparison_report(
        repo_path,
        delivery_tip,
        merged_ref,
        compared_at,
        delivery_base,
        declared_delivery_paths,
        None,
    )?;
    Ok(integration_comparison_summary(
        &report,
        &report_path,
        ComparisonPreview::Paths,
    ))
}

pub(super) enum ComparisonPreview {
    Counts,
    Paths,
}

pub(super) fn integration_comparison_summary(
    report: &IntegrationComparisonReport,
    report_path: &Path,
    preview: ComparisonPreview,
) -> String {
    let differing = match preview {
        ComparisonPreview::Counts => String::new(),
        ComparisonPreview::Paths => {
            // Share one sorted preview for differing and missing paths without truncating the report.
            let paths = report
                .differing_paths
                .iter()
                .chain(&report.missing_paths)
                .map(|record| record.path.as_str());
            format!(
                " Comparison still differs on: {}",
                comparison_path_summary(paths)
            )
        }
    };
    format!(
        "Delivery tip: {}; merged_ref: {}. Path counts against {}: {} paths matching, {} paths differing, {} paths missing.{differing}\nFull per-path comparison: {}.",
        report.delivery_tip,
        report.merged_ref,
        report.compared_at,
        report.matching_paths.len(),
        report.differing_paths.len(),
        report.missing_paths.len(),
        report_path.display(),
    )
}

pub(super) fn partial_mismatch_with_comparison(
    mut refusal: Refusal,
    repo_path: &str,
    tip: &str,
    merged: &str,
    delivery_base: Option<&str>,
    declared_delivery_paths: Option<&[String]>,
) -> Result<Refusal, Refusal> {
    if refusal.code == "partial_left_out_mismatch" {
        let (_, path) = integration_comparison_report(
            repo_path,
            tip,
            merged,
            merged,
            delivery_base,
            declared_delivery_paths,
            None,
        )?;
        refusal
            .message
            .push_str(&format!("\nFull per-path comparison: {}.", path.display()));
    }
    Ok(refusal)
}
