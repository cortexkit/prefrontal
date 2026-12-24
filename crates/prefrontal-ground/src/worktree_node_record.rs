//! What a checkout's record says about its Node packages.

use super::TaskWorktree;
use std::path::Path;

const NODE_HYDRATION_FAILED: &str = "worktree_node_hydration_failed:";

pub fn node_hydration_failure(worktree: &TaskWorktree) -> Option<&str> {
    worktree
        .hydration_errors
        .iter()
        .find(|error| error.starts_with(NODE_HYDRATION_FAILED))
        .map(String::as_str)
}

/// Keep a failed dependency install on the checkout's record, from which the worker is told.
pub fn record_node_hydration_failure(worktree: &mut TaskWorktree, error: &str) {
    worktree
        .hydration_errors
        .push(if error.starts_with(NODE_HYDRATION_FAILED) {
            error.to_owned()
        } else {
            format!("{NODE_HYDRATION_FAILED} {error}")
        });
}

/// Take a failed dependency install off the checkout's record.
pub fn take_node_hydration_failure(worktree: &mut TaskWorktree) -> Option<String> {
    let failure = node_hydration_failure(worktree)?.to_owned();
    worktree
        .hydration_errors
        .retain(|error| !error.starts_with(NODE_HYDRATION_FAILED));
    Some(failure)
}

pub fn node_hydration_failure_notice(worktree: &TaskWorktree, error: &str) -> String {
    super::node_hydration::failure_notice(Path::new(&worktree.path), error)
}

/// Note on the checkout's record that its packages are in place.
pub fn mark_node_packages_present(worktree: &mut TaskWorktree) {
    if !worktree
        .hydrated_paths
        .iter()
        .any(|path| path == "node_modules")
    {
        worktree.hydrated_paths.push("node_modules".into());
        worktree.hydrated_paths.sort();
    }
}
