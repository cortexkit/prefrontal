//! Scratch repositories with commits to review.

use super::*;

/// A scratch git repository with an identity configured, for fixtures that
/// need real commits and ranges.
pub fn budget_fixture_repo(label: &str) -> String {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delivery-review-{label}-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&repo).unwrap();
    let path = repo.to_string_lossy().into_owned();
    for args in [
        &["init", "-q"][..],
        &["config", "user.email", "review@example.invalid"],
        &["config", "user.name", "Review Fixture"],
        &["config", "commit.gpgsign", "false"],
    ] {
        git_text(&path, args).unwrap();
    }
    path
}

pub fn budget_fixture_commit(repo: &str, message: &str) -> String {
    git_text(repo, &["add", "."]).unwrap();
    git_text(repo, &["commit", "-qm", message]).unwrap();
    git_text(repo, &["rev-parse", "HEAD"]).unwrap()
}

pub fn budget_fixture_worktree(repo: &str, base: String) -> TaskWorktree {
    linked_review_fixture(repo, base, "unused")
}

/// Keep both linked checkouts under the scratch repository so one cleanup removes them.
pub fn linked_review_fixture(repo: &str, base: String, branch: &str) -> TaskWorktree {
    let integration = format!("{repo}/.git/review-target");
    git_text(
        repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "review-target",
            &integration,
            &base,
        ],
    )
    .unwrap();
    let path = format!("{repo}/.git/review-worker");
    git_text(repo, &["worktree", "add", "-qb", branch, &path, "HEAD"]).unwrap();
    let mut worker =
        TaskWorktree::new(path, branch.into(), base, integration, false, false, vec![]);
    worker.bind_git_and_protect().unwrap();
    worker
}
