//! Whether a worker's commit has arrived in another branch: merged, squashed or picked.

use super::*;

pub fn is_worktree_commit_integrated(worktree: &TaskWorktree, commit_sha: &str) -> bool {
    // Cleanup deletes what counts as integrated, so this looks at every commit that HEAD
    // doesn't have, not only at those after the task's base.
    is_worktree_commit_integrated_at_ref(worktree, commit_sha, "HEAD", None)
}

pub(super) fn is_worktree_commit_integrated_at_ref(
    worktree: &TaskWorktree,
    commit_sha: &str,
    integration_ref: &str,
    base: Option<&str>,
) -> bool {
    let repo = &worktree.repo_root;
    if is_commit_integrated_in_repo_at_ref(repo, commit_sha, integration_ref, base) {
        return true;
    }
    // The inactivity janitor WIP-commits whatever the worker left dirty (often run
    // artifacts) before reclaiming a directory. That commit sits on top of the real
    // work and is never merged, which made every dirty-then-reclaimed task
    // permanently unacceptable. Walk first-parent past consecutive janitor
    // auto-commits and accept when the underlying work is integrated; the deleted
    // branch tip is still reported loudly with its recovery command, so the
    // auto-committed bytes stay recoverable.
    let mut cursor = commit_sha.to_string();
    for _ in 0..RECLAIM_AUTOCOMMIT_WALK_LIMIT {
        let Ok(subject) = git(&worktree.repo_root, &["log", "-1", "--format=%s", &cursor]) else {
            return false;
        };
        if !is_preservation_commit_subject(subject.trim()) {
            return false;
        }
        let Ok(parent) = git(&worktree.repo_root, &["rev-parse", &format!("{cursor}^")]) else {
            return false;
        };
        let parent = parent.trim().to_string();
        if is_commit_integrated_in_repo_at_ref(repo, &parent, integration_ref, base) {
            return true;
        }
        cursor = parent;
    }
    false
}

/// True when `commit_sha` is integrated into the repository's checked-out HEAD: it is an
/// ancestor (a merge), merging it changes nothing in HEAD's tree (a squash merge), or every
/// commit it adds has a patch-identical commit on HEAD while HEAD has since changed the same
/// lines (a cherry-pick after the parent moved on). A patch that merges cleanly but would still
/// change HEAD is missing from HEAD, for example a cherry-pick that was later reverted, and is
/// not integrated whatever its patch history says.
pub(super) fn is_commit_integrated_in_repo(repo_root: &str, commit_sha: &str) -> bool {
    is_commit_integrated_in_repo_at_ref(repo_root, commit_sha, "HEAD", None)
}

/// `base`, if given, is where the delivery starts; see [`combined_line_evidence`].
fn is_commit_integrated_in_repo_at_ref(
    repo_root: &str,
    commit_sha: &str,
    integration_ref: &str,
    base: Option<&str>,
) -> bool {
    if commit_sha.is_empty() {
        return false;
    }
    static CACHE: OnceLock<Mutex<CommitKeyedCache<ContainmentVerdict>>> = OnceLock::new();
    cached_containment(
        &CACHE,
        repo_root,
        commit_sha,
        integration_ref,
        base,
        |tip, target, base| commit_integration_evidence(repo_root, tip, target, base),
    )
    .is_ok_and(|evidence| evidence.is_some())
}

fn commit_integration_evidence(
    repo_root: &str,
    commit_sha: &str,
    integration_ref: &str,
    base: Option<&str>,
) -> ContainmentVerdict {
    if is_ancestor(repo_root, commit_sha, integration_ref)? {
        return Ok(Some(Vec::new()));
    }

    let merge = git_probe_merge(repo_root, integration_ref, commit_sha).map_err(|error| {
        if error.code == virtual_merge::MERGE_FAILED {
            Refusal::new("integration_check_failed", error.message)
        } else {
            error
        }
    })?;
    if merge.clean {
        // A clean merge: integrated exactly when it leaves HEAD's tree unchanged.
        let parent_tree = git(
            repo_root,
            &["rev-parse", &format!("{integration_ref}^{{tree}}")],
        )
        .map_err(|error| Refusal::new("integration_check_failed", error))?;
        Ok((merge.tree.as_deref() == Some(parent_tree.trim())).then(Vec::new))
    } else {
        // Conflicts: HEAD changed the task's lines after it. When `git cherry` finds a
        // patch-identical commit on HEAD for every task commit, the delivery landed by
        // cherry-pick and later work built on it.
        patch_integration_evidence(repo_root, commit_sha, integration_ref, base)
    }
}
