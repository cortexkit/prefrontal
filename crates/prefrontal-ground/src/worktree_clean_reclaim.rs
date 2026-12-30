//! Remove a checkout only when its task branch contains all recoverable work.

use super::{TaskWorktree, WorktreeDirtyClassification, WorktreeRemovalResult, WorktreesConfig};
use std::path::Path;

pub fn ready(worktree: &TaskWorktree) -> bool {
    let Ok(_git) = crate::git_policy::worker::task_scope(worktree, &worktree.branch) else {
        return false;
    };
    super::validate_registered_removal(&worktree.path, &worktree.repo_root, Some(&worktree.branch))
        .is_ok()
        && super::require_worktree_branch_ready(
            worktree,
            "reclaim a clean checkout and keep its branch",
        )
        .is_ok()
        && super::read_worktree_dirty_status(&worktree.path).is_some_and(|status| status.is_empty())
        && matches!(
            super::classify_reclaim_dirty_status(&worktree.path, &worktree.repo_root),
            Ok(WorktreeDirtyClassification::Clean | WorktreeDirtyClassification::Droppings)
        )
}

/// Caller holds the task operation and teardown guards. Git has the final say
/// if a dirty file appears after the individual evidence checks.
pub fn remove_after_teardown(
    worktree: &TaskWorktree,
    config: &WorktreesConfig,
    still_owned: impl FnOnce() -> bool,
) -> WorktreeRemovalResult {
    let path = Path::new(&worktree.path);
    let remove = || -> Result<(), String> {
        let lease = super::node_hydration::lock_for_removal(path)?;
        if !ready(worktree) || !still_owned() {
            return Err("checkout must still be clean on its protected task branch".into());
        }
        super::write_reclaim_marker_before_removal(
            &worktree.path,
            Some(&worktree.branch),
            Some(&worktree.repo_root),
            "clean_overflow_worktree_reclaim",
        )?;
        super::removal::park_before_git_removal(path, &worktree.repo_root, config, lease.as_ref())?;
        let seal = crate::git_policy::worker::CheckoutSealCleanup::capture(path);
        super::git(
            &worktree.repo_root,
            &[
                "worktree",
                "remove",
                "--",
                &prefrontal_process::git_path_str(&worktree.path),
            ],
        )?;
        seal.forget();
        super::remove_hydration_manifest(&worktree.path);
        Ok(())
    };
    let result = remove();
    WorktreeRemovalResult {
        removed: result.is_ok(),
        branch_deleted: false,
        error: result.err(),
    }
}
