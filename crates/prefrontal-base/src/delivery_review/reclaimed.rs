//! What a review says about a delivery whose worktree was reclaimed.

use super::*;

/// The accepted delivery ref, only when it currently resolves to a commit in
/// `repo_root`. The task branch is deleted with the worktree, but this ref
/// keeps an unintegrated delivery reachable.
pub(crate) fn accepted_delivery_ref_if_present(
    repo_root: &str,
    background_task_id: &str,
) -> Option<String> {
    if background_task_id.trim().is_empty() || !Path::new(repo_root).is_dir() {
        return None;
    }
    let reference = crate::worktree::accepted_delivery_ref(background_task_id);
    git_text(repo_root, &["rev-parse", "--verify", "--quiet", &reference])
        .ok()
        .map(|_| reference)
}

/// How every reclaimed-worktree error starts, so callers can recognize one.
pub(crate) const RECLAIMED_WORKTREE: &str = "the worktree was reclaimed";

/// Whether `reason` reports a reclaimed worktree whose branch cannot be read.
pub(crate) fn is_reclaimed_branch_error(reason: &str) -> bool {
    reason.starts_with(RECLAIMED_WORKTREE)
}

/// Name the accepted delivery ref when it keeps the commits, or say plainly
/// that no such ref does. Callers append this to a reclaimed-branch error so
/// reviewers can tell where the delivery's commits live.
pub(crate) fn accepted_delivery_sentence(
    repo_root: &str,
    background_task_id: Option<&str>,
) -> String {
    let present =
        background_task_id.and_then(|task_id| accepted_delivery_ref_if_present(repo_root, task_id));
    match present {
        Some(reference) => {
            format!("the accepted delivery ref {reference} still holds the delivery's commits")
        }
        None => "no accepted delivery ref holds the delivery's commits".to_string(),
    }
}

/// Append the accepted-ref sentence to a reclaimed-branch error. Other errors
/// pass through unchanged so live checkouts keep today's text.
pub(super) fn enrich_reclaimed_error(
    reason: String,
    worktree: Option<&TaskWorktree>,
    checkout: Option<CheckoutMetadata<'_>>,
) -> String {
    if !is_reclaimed_branch_error(&reason) {
        return reason;
    }
    let Some(worktree) = worktree else {
        return reason;
    };
    format!(
        "{reason}\n{}",
        accepted_delivery_sentence(
            &worktree.repo_root,
            checkout.map(|checkout| checkout.background_task_id)
        )
    )
}
