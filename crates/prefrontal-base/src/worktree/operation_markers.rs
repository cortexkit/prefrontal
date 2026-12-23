use super::{git, WorktreeStateRefusal};
use std::path::{Path, PathBuf};

pub(super) const ACTIVE_OPERATION_MARKERS: [(&str, &str); 7] = [
    ("rebase", "rebase-merge"),
    ("rebase", "rebase-apply"),
    ("merge", "MERGE_HEAD"),
    ("cherry-pick", "CHERRY_PICK_HEAD"),
    ("revert", "REVERT_HEAD"),
    ("bisect", "BISECT_LOG"),
    ("bisect", "BISECT_START"),
];

/// Resolve every operation marker's git path with ONE `git rev-parse` call
/// (one `--git-path` per name; git answers one line per name, in order).
/// Reclaim admission runs this per worktree every pass; seven children per
/// worktree was most of the pass's subprocess wall.
pub(super) fn active_operation_marker_paths(
    worktree_path: &str,
) -> Result<Vec<PathBuf>, WorktreeStateRefusal> {
    // `--git-path` binds to the one name that follows it, so it is repeated per marker.
    let mut args = vec!["rev-parse"];
    for (_, name) in ACTIVE_OPERATION_MARKERS {
        args.push("--git-path");
        args.push(name);
    }
    let raw = git(worktree_path, &args).map_err(|e| {
        WorktreeStateRefusal::new(
            "worktree_uninspectable",
            format!(
                "Cannot inspect git state for {worktree_path}: {e}. Resolve the worktree manually, then retry."
            ),
        )
    })?;
    let lines: Vec<&str> = raw.lines().collect();
    if lines.len() != ACTIVE_OPERATION_MARKERS.len() {
        return Err(WorktreeStateRefusal::new(
            "worktree_uninspectable",
            format!(
                "Cannot inspect git state for {worktree_path}: git rev-parse --git-path answered {} path(s) for {} name(s). Resolve the worktree manually, then retry.",
                lines.len(),
                ACTIVE_OPERATION_MARKERS.len()
            ),
        ));
    }
    Ok(lines
        .into_iter()
        .map(|line| {
            let path = PathBuf::from(line.trim());
            if path.is_absolute() {
                path
            } else {
                Path::new(worktree_path).join(path)
            }
        })
        .collect())
}

pub(super) fn active_worktree_operation(
    worktree_path: &str,
) -> Result<Option<&'static str>, WorktreeStateRefusal> {
    let paths = active_operation_marker_paths(worktree_path)?;
    for ((operation, _), path) in ACTIVE_OPERATION_MARKERS.iter().zip(paths) {
        if path.exists() {
            return Ok(Some(operation));
        }
    }
    Ok(None)
}
