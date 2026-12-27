//! Whether a delivery's tree is contained in a target: per-path comparison and
//! the paths Git reports in conflict when it builds a virtual merge.

use super::*;
use std::borrow::Cow;

/// A clean virtual merge proves containment without searching individual commits.
/// Unrelated histories have no merge tree: compare only the worker's own paths.
pub(super) fn delivery_tree_containment(
    repo_path: &str,
    delivery_tip: &str,
    merged: &str,
    recorded_base: Option<&str>,
) -> Result<(bool, String), Refusal> {
    let (contained, paths) =
        match delivery_tree_remaining(repo_path, delivery_tip, merged, recorded_base) {
            Ok(result) => result,
            // Ordinary verification can still fall back to patch evidence when Git
            // cannot produce a virtual merge tree. Partial acceptance needs exact paths.
            Err(error) if error.code == "containment_tree_unavailable" => {
                return Ok((false, String::new()))
            }
            Err(error) => return Err(error),
        };
    let remaining = if paths.is_empty() {
        String::new()
    } else {
        format!(
            "\nFiles that would still change: {}",
            comparison_path_summary(paths.iter().map(String::as_str))
        )
    };
    Ok((contained, remaining))
}

pub(super) fn delivery_tree_remaining(
    repo_path: &str,
    delivery_tip: &str,
    merged: &str,
    recorded_base: Option<&str>,
) -> Result<(bool, Vec<String>), Refusal> {
    let comparison = compare_delivery_tree(repo_path, delivery_tip, merged, recorded_base)?;
    Ok((comparison.remaining.is_empty(), comparison.remaining))
}

#[derive(Default)]
pub(super) struct DeliveryTreeComparison {
    pub(super) remaining: Vec<String>,
    pub(super) conflicts: BTreeMap<String, DeliveryConflict>,
}

pub(super) fn compare_delivery_tree(
    repo_path: &str,
    delivery_tip: &str,
    merged: &str,
    recorded_base: Option<&str>,
) -> Result<DeliveryTreeComparison, Refusal> {
    compare_delivery_tree_with_paths(repo_path, delivery_tip, merged, recorded_base, None)
}

pub(super) fn compare_delivery_tree_with_paths(
    repo_path: &str,
    delivery_tip: &str,
    merged: &str,
    recorded_base: Option<&str>,
    facts: Option<&DeliveryPathFacts>,
) -> Result<DeliveryTreeComparison, Refusal> {
    let branch_paths = |base: &str| match facts.filter(|facts| facts.base == base) {
        Some(facts) => Ok(Cow::Borrowed(facts.branch_paths.as_slice())),
        None => changed_paths(repo_path, base, delivery_tip).map(Cow::Owned),
    };
    let base = recorded_delivery_base(repo_path, delivery_tip, recorded_base)?;
    let fork = common_ancestor(repo_path, delivery_tip, merged)?;
    let Some(fork) = fork else {
        let base = base.ok_or_else(|| Refusal::new(
            "delivery_base_unknown",
            "unrelated histories require the delivery's recorded base; recover its starting commit before retrying settlement",
        ))?;
        let remaining =
            differing_delivered_blobs(repo_path, delivery_tip, merged, &branch_paths(&base)?)?;
        return Ok(DeliveryTreeComparison {
            remaining,
            ..Default::default()
        });
    };
    let merge_base = match base.as_deref() {
        Some(base) if is_ancestor(repo_path, base, merged)? => base,
        _ => &fork,
    };
    let objects = git_commands::MergeObjects::for_raw(repo_path)?;
    let no_tree = || {
        Refusal::new(
            "containment_tree_unavailable",
            "git merge-tree did not produce a tree",
        )
    };
    let merge = objects
        .virtual_merge(repo_path, Some(merge_base), [merged, delivery_tip])
        .map_err(|error| {
            if error.code == virtual_merge::MERGE_FAILED {
                no_tree()
            } else {
                error
            }
        })?;
    let tree = merge.tree.ok_or_else(no_tree)?;
    let target = git(repo_path, &["rev-parse", &format!("{merged}^{{tree}}")])
        .map_err(|error| Refusal::new("containment_check_failed", error))?;
    if merge.clean && tree == target {
        return Ok(DeliveryTreeComparison::default());
    }
    // A virtual merge can also expose drift in inherited starting content. Only
    // paths changed by the delivery itself belong to its containment claim.
    let delivery_base = base.as_deref().unwrap_or(&fork);
    let branch_paths = branch_paths(delivery_base)?;
    let delivered: BTreeSet<_> = branch_paths.iter().map(String::as_str).collect();
    let mut conflicts = if merge.clean {
        BTreeMap::new()
    } else {
        match merge.conflicts {
            Some(paths) if !paths.is_empty() => delivered
                .iter()
                .filter_map(|path| {
                    let overlaps_directory =
                        path.match_indices('/')
                            .any(|(end, _)| paths.contains_key(&path[..end]))
                            || paths.range(format!("{path}/")..).next().is_some_and(
                                |(child, _)| {
                                    child
                                        .strip_prefix(*path)
                                        .is_some_and(|suffix| suffix.starts_with('/'))
                                },
                            );
                    if overlaps_directory {
                        Some((path.to_string(), DeliveryConflict::Other))
                    } else {
                        paths.get(*path).map(|kind| (path.to_string(), *kind))
                    }
                })
                .collect(),
            // If Git cannot identify the conflicted paths, its tree cannot prove containment.
            _ => delivered
                .iter()
                .map(|path| (path.to_string(), DeliveryConflict::Other))
                .collect(),
        }
    };
    let remaining: BTreeSet<_> =
        changed_paths_with(&target, &tree, |args| objects.git_raw(repo_path, args))?
            .into_iter()
            .filter(|path| delivered.contains(path.as_str()))
            .chain(conflicts.keys().cloned())
            .collect();
    let remaining: Vec<_> = remaining.into_iter().collect();
    // Git also reports a conflict where both sides ended the same way: a file
    // that the delivery deletes conflicts with a new file on the other side that
    // Git takes for its rename. A path that is equal in both trees, or in
    // neither, owes nothing.
    let remaining = differing_delivered_blobs(repo_path, delivery_tip, merged, &remaining)?;
    conflicts.retain(|path, _| remaining.contains(path));
    Ok(DeliveryTreeComparison {
        remaining,
        conflicts,
    })
}

/// The paths among `candidates` that `merged` still lacks a delivered change in: merging the
/// commits after `base` changes them there without a conflict. A conflict proves nothing either
/// way, because the change can have landed before the lines around it changed again.
pub(super) fn paths_a_clean_merge_changes(
    repo_path: &str,
    base: &str,
    delivery_tip: &str,
    merged: &str,
    candidates: &BTreeSet<String>,
) -> Result<BTreeSet<String>, Refusal> {
    let objects = git_commands::MergeObjects::for_raw(repo_path)?;
    let merge = match objects.virtual_merge(repo_path, Some(base), [merged, delivery_tip]) {
        Ok(merge) => merge,
        Err(error) if error.code == virtual_merge::MERGE_FAILED => return Ok(BTreeSet::new()),
        Err(error) => return Err(error),
    };
    let conflicts = if merge.clean {
        BTreeMap::new()
    } else {
        merge.conflicts.unwrap_or_default()
    };
    // Without the names of the conflicted paths, the tree says nothing about any path.
    let Some(tree) = merge.tree.filter(|_| merge.clean || !conflicts.is_empty()) else {
        return Ok(BTreeSet::new());
    };
    let target = git(repo_path, &["rev-parse", &format!("{merged}^{{tree}}")])
        .map_err(|error| Refusal::new("containment_check_failed", error))?;
    Ok(
        changed_paths_with(&target, &tree, |args| objects.git_raw(repo_path, args))?
            .into_iter()
            .filter(|path| candidates.contains(path) && !conflicts.contains_key(path))
            .collect(),
    )
}

/// Exit 1 without stderr means there is no common ancestor, not a Git failure.
pub(super) fn common_ancestor(
    repo_path: &str,
    tip: &str,
    merged: &str,
) -> Result<Option<String>, Refusal> {
    let output = git_raw(repo_path, &["merge-base", tip, merged])?;
    if output.status.success() {
        return Ok(Some(
            String::from_utf8_lossy(&output.stdout).trim().to_string(),
        ));
    }
    if output.status.code() == Some(1) && output.stdout.is_empty() && output.stderr.is_empty() {
        return Ok(None);
    }
    Err(Refusal::new(
        "containment_check_failed",
        format!("git merge-base {tip} {merged}: {}", git_failure(&output)),
    ))
}

/// Compare the net delivery's paths, including both ends of renames, deletions,
/// binary blobs and executable modes. Unchanged starting content is not owed by
/// a worker when the public history was rewritten.
pub(super) fn delivery_blob_remaining(
    repo_path: &str,
    base: &str,
    tip: &str,
    merged: &str,
) -> Result<Vec<String>, Refusal> {
    let delivered = changed_paths(repo_path, base, tip)?;
    differing_delivered_blobs(repo_path, tip, merged, &delivered)
}

fn differing_delivered_blobs(
    repo_path: &str,
    tip: &str,
    merged: &str,
    delivered: &[String],
) -> Result<Vec<String>, Refusal> {
    if delivered.is_empty() {
        return Ok(Vec::new());
    }
    let differing = differing_path_set(repo_path, tip, merged)?;
    Ok(delivered
        .iter()
        .filter(|path| differing.contains(path.as_bytes()))
        .cloned()
        .collect())
}

pub(super) fn differing_path_set(
    repo_path: &str,
    base: &str,
    tip: &str,
) -> Result<BTreeSet<Vec<u8>>, Refusal> {
    let mut differing: BTreeSet<_> = changed_path_bytes(repo_path, base, tip)?
        .into_iter()
        .collect();
    // A literal Git pathspec also covers descendants. A delivered deletion can
    // therefore still differ when the public tree replaces the file with a directory.
    for path in differing.clone() {
        for (index, byte) in path.iter().enumerate() {
            if *byte == b'/' {
                differing.insert(path[..index].to_vec());
            }
        }
    }
    Ok(differing)
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct IntegrationTreeEntry {
    pub(super) mode: String,
    pub(super) kind: String,
    pub(super) object: String,
}

#[derive(Debug, Serialize)]
pub(super) struct IntegrationPathRecord {
    pub(super) path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) renamed_from: Option<String>,
    pub(super) delivery: Option<IntegrationTreeEntry>,
    pub(super) merged: Option<IntegrationTreeEntry>,
}

#[derive(Debug, Serialize)]
pub(super) struct IntegrationComparisonReport {
    pub(super) delivery_tip: String,
    pub(super) merged_ref: String,
    pub(super) compared_at: String,
    pub(super) matching_paths: Vec<IntegrationPathRecord>,
    pub(super) differing_paths: Vec<IntegrationPathRecord>,
    pub(super) missing_paths: Vec<IntegrationPathRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) detail: Option<serde_json::Value>,
}
