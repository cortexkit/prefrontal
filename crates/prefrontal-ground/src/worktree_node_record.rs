//! What a checkout's record says about its Node packages.

use super::TaskWorktree;
use std::path::Path;

const NODE_HYDRATION_FAILED: &str = "worktree_node_hydration_failed:";
/// A copy of the main checkout's packages stands in for an install.
const NODE_PACKAGES_COPIED: &str = "worktree_node_packages_copied:";
/// Why there are no packages when the settings hold an empty list of setup commands. It's kept
/// like a failed install, because the worker has to be told in the same places.
pub(super) const SETUP_IS_NONE: &str = "Node dependencies were not installed, because the setup commands of this project are set to none.";

pub(super) fn failure_note(error: &str) -> String {
    format!("{NODE_HYDRATION_FAILED} {error}")
}

pub(super) fn copy_note(install_error: &str) -> String {
    format!("{NODE_PACKAGES_COPIED} {install_error}")
}

pub(super) fn is_copy_note(line: &str) -> bool {
    line.starts_with(NODE_PACKAGES_COPIED)
}

/// Drop what an earlier dependency hydration noted. The next one notes what still holds.
pub(super) fn forget_package_notes(worktree: &mut TaskWorktree) {
    worktree.hydration_errors.retain(|line| {
        !line.starts_with(NODE_HYDRATION_FAILED)
            && !is_copy_note(line)
            && !super::node_hydration::is_missing_inputs_notice(line)
    });
}

/// The failed dependency install on the checkout's record, also when a copy of the main
/// checkout's packages stands in for it. The worker is told of either.
pub fn node_hydration_failure(worktree: &TaskWorktree) -> Option<&str> {
    worktree
        .hydration_errors
        .iter()
        .find(|line| line.starts_with(NODE_HYDRATION_FAILED) || is_copy_note(line))
        .map(String::as_str)
}

/// Whether the checkout's packages are an unverified copy of the main checkout's.
pub(super) fn holds_copy(worktree: &TaskWorktree) -> bool {
    node_hydration_failure(worktree).is_some_and(is_copy_note)
}

/// The person's settings, not a failure, prevented an install.
pub fn node_install_is_off(error: &str) -> bool {
    error.ends_with(SETUP_IS_NONE)
}

/// This line reports nothing that preparing the checkout again has to repair.
pub(super) fn is_skip_notice(line: &str) -> bool {
    super::node_hydration::is_missing_inputs_notice(line)
        || node_install_is_off(line)
        || is_copy_note(line)
}

/// Keep a failed dependency install on the checkout's record, from which the worker is told.
pub fn record_node_hydration_failure(worktree: &mut TaskWorktree, error: &str) {
    worktree
        .hydration_errors
        .push(if error.starts_with(NODE_HYDRATION_FAILED) {
            error.to_owned()
        } else {
            failure_note(error)
        });
}

/// Take a failed dependency install that left the checkout without packages off its record.
/// The note of a copy stays, so that the worker is told of it.
pub fn take_node_hydration_failure(worktree: &mut TaskWorktree) -> Option<String> {
    let failure = worktree
        .hydration_errors
        .iter()
        .find(|line| line.starts_with(NODE_HYDRATION_FAILED))?
        .to_owned();
    worktree
        .hydration_errors
        .retain(|error| !error.starts_with(NODE_HYDRATION_FAILED));
    Some(failure)
}

/// What the worker is told about the line that `node_hydration_failure` returned.
pub fn node_hydration_failure_notice(worktree: &TaskWorktree, error: &str) -> String {
    if node_install_is_off(error) {
        return if is_copy_note(error) {
            "This project's settings run no setup commands, so prefrontal installed nothing. It copied the main checkout's installed packages instead, without checking that they match this branch.".into()
        } else {
            SETUP_IS_NONE.into()
        };
    }
    let root = Path::new(&worktree.path);
    match error.strip_prefix(NODE_PACKAGES_COPIED) {
        Some(error) => super::node_hydration::copy_notice(root, error),
        None => super::node_hydration::failure_notice(root, error),
    }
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
