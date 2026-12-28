use std::collections::{BTreeSet, HashMap, HashSet};

use serde_json::Value;

use super::{DiffFile, COVERAGE_EXAMPLE_LIMIT, FILE_LIST_NARROW_HINT};
use crate::delivery_review::path_history::declared_paths;

/// The diff lists a moved file once, under its new name. A worker may declare the old
/// name, too, or only that one, and both mean the same entry.
pub(super) fn declared_as_in_diff(declared: Vec<String>, files: &[DiffFile]) -> Vec<String> {
    let new_names: HashMap<&str, &str> = files
        .iter()
        .filter_map(|file| Some((file.rename_from.as_deref()?, file.path.as_str())))
        .collect();
    let in_diff: HashSet<&str> = files.iter().map(|file| file.path.as_str()).collect();
    declared
        .into_iter()
        .map(|path| {
            let name = path.trim().trim_start_matches("./");
            match new_names.get(name) {
                Some(new_name) if !in_diff.contains(name) => (*new_name).to_owned(),
                _ => path,
            }
        })
        .collect()
}

pub(super) fn diff_declaration_divergence_with_paths(
    claims: &Value,
    files: &[DiffFile],
    carried_paths: &BTreeSet<String>,
    uncarried_paths: &BTreeSet<String>,
) -> Option<String> {
    let declared: Vec<_> = declared_as_in_diff(declared_paths(claims)?, files)
        .iter()
        .map(|path| path.trim().trim_start_matches("./").to_string())
        .filter(|path| !path.is_empty() && !carried_paths.contains(path))
        .collect();
    if declared.is_empty() {
        return None;
    }
    let diff_paths: Vec<_> = files.iter().map(|file| file.path.clone()).collect();
    let path_sets = crate::worktree::settlement_delivery_paths(Some(&declared), &diff_paths);
    let rendered: BTreeSet<_> = diff_paths
        .iter()
        .map(|path| path.trim().trim_start_matches("./").to_string())
        .collect();
    let declaration_only_paths: BTreeSet<_> =
        path_sets.delivery.difference(&rendered).cloned().collect();
    let diff_only = path_sets.diff_only.len();
    let declaration_only = declaration_only_paths.len();
    if diff_only == 0 && declaration_only == 0 {
        return None;
    }
    let mut coverage = format!(
        "DIFF/DECLARATION COVERAGE DIFFERS: {diff_only} diff-only paths, {declaration_only} declaration-only paths. \
         Cause unresolved for remaining paths; verify base and provenance. All diff paths retained."
    );
    for (label, paths, count) in [
        ("diff-only", &path_sets.diff_only, diff_only),
        (
            "declaration-only",
            &declaration_only_paths,
            declaration_only,
        ),
    ] {
        if count == 0 {
            continue;
        }
        coverage.push_str(&format!(
            "\n  {label} examples ({} of {count}):",
            count.min(COVERAGE_EXAMPLE_LIMIT),
        ));
        for path in paths.iter().take(COVERAGE_EXAMPLE_LIMIT) {
            coverage.push_str(&format!("\n    {path}"));
        }
    }
    let uncarried_declared: Vec<_> = declaration_only_paths
        .iter()
        .filter(|path| uncarried_paths.contains(*path))
        .take(COVERAGE_EXAMPLE_LIMIT)
        .collect();
    if !uncarried_declared.is_empty() {
        coverage.push_str(
            "\n  ignored declaration-only paths not carried (will be deleted with the worktree):",
        );
        for path in uncarried_declared {
            coverage.push_str(&format!("\n    {path}"));
        }
    }
    coverage.push_str(&format!("\n{FILE_LIST_NARROW_HINT}"));
    Some(coverage)
}
