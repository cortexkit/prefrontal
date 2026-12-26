use super::{
    branch_head_sha, commit_tree, ensure_registered_push_protection, ensure_sibling_links, git,
    pool_binding, pool_git_scope, read_worktree_dirty_status, read_worktree_head_sha,
    registered_worktree_on_branch_at, WorktreeError,
};
use std::path::Path;

#[derive(Debug)]
pub enum PoolCheckoutError {
    Refused(WorktreeError),
    Mutation(WorktreeError),
}

pub fn pool_checkout_preflight(
    repo_root: &str,
    path: &str,
    pool_branch: &str,
    target_branch: &str,
) -> Result<String, WorktreeError> {
    let expected_pool_sha = branch_head_sha(repo_root, pool_branch)
        .ok_or_else(|| WorktreeError::InvalidExistingPath("pool branch ref is absent".into()))?;
    let _git = pool_git_scope(repo_root, path, &expected_pool_sha)?;
    check_pool_registration(repo_root, path, pool_branch, &expected_pool_sha)?;
    check_target_branch_absent(repo_root, target_branch)?;
    Ok(expected_pool_sha)
}

fn check_pool_registration(
    repo_root: &str,
    path: &str,
    pool_branch: &str,
    expected_pool_sha: &str,
) -> Result<(), WorktreeError> {
    if !registered_worktree_on_branch_at(repo_root, path, pool_branch, expected_pool_sha) {
        return Err(WorktreeError::InvalidExistingPath(format!(
            "pool path {path} is not registered on {pool_branch} at {expected_pool_sha}"
        )));
    }
    Ok(())
}

fn check_target_branch_absent(repo_root: &str, target_branch: &str) -> Result<(), WorktreeError> {
    if branch_head_sha(repo_root, target_branch).is_some() {
        return Err(WorktreeError::InvalidExistingPath(format!(
            "target task branch {target_branch} already exists"
        )));
    }
    Ok(())
}

pub fn prepare_pool_worktree_for_task(
    repo_root: &str,
    path: &str,
    pool_branch: &str,
    target_branch: &str,
    expected_pool_sha: &str,
    expected_base_sha: &str,
) -> Result<String, PoolCheckoutError> {
    let (id, _git) =
        pool_binding(repo_root, path, expected_base_sha).map_err(PoolCheckoutError::Refused)?;
    check_pool_registration(repo_root, path, pool_branch, expected_pool_sha)
        .map_err(PoolCheckoutError::Refused)?;
    // HEAD and the index are unchanged by unstaged edits and new untracked files.
    // Check cleanliness under the slot guard, not in the ref-only preflight.
    if read_worktree_dirty_status(path)
        .as_deref()
        .is_none_or(|status| !status.is_empty())
    {
        return Err(PoolCheckoutError::Refused(
            WorktreeError::InvalidExistingPath(format!("pool path {path} is dirty or unreadable")),
        ));
    }
    check_target_branch_absent(repo_root, target_branch).map_err(PoolCheckoutError::Refused)?;
    mutate_pool_checkout(
        repo_root,
        path,
        target_branch,
        expected_pool_sha,
        expected_base_sha,
        &id,
    )
    .map_err(PoolCheckoutError::Mutation)?;
    super::prepare::hand_over_kept_changes(repo_root, path, pool_branch, target_branch);
    Ok(id)
}

fn mutate_pool_checkout(
    repo_root: &str,
    path: &str,
    target_branch: &str,
    expected_pool_sha: &str,
    expected_base_sha: &str,
    id: &str,
) -> Result<(), WorktreeError> {
    ensure_registered_push_protection(repo_root, path, Some(id))?;
    // Ready pool slots have never hosted a worker. Keep their installed dependencies: the
    // preparation fingerprint covers the manifests, so a manifest change reinstalls. Keep
    // their build output only when the task's tree is the tree the slot was built from.
    // Otherwise the preparation fingerprint, which covers the tree, reruns the build, and
    // removing the old output first keeps files the new tree no longer produces from
    // surviving the rebuild.
    let same_tree = commit_tree(path, expected_pool_sha)
        .is_ok_and(|tree| commit_tree(path, expected_base_sha).is_ok_and(|base| base == tree));
    git(path, &["reset", "--hard", expected_base_sha]).map_err(WorktreeError::Git)?;
    let mut clean = vec!["clean", "-fdx", "-e", "node_modules/"];
    if same_tree {
        clean.extend(["-e", "dist/"]);
    }
    git(path, &clean).map_err(WorktreeError::Git)?;
    git(path, &["checkout", "-b", target_branch]).map_err(WorktreeError::Git)?;
    if read_worktree_head_sha(path).as_deref() != Some(expected_base_sha)
        || !registered_worktree_on_branch_at(repo_root, path, target_branch, expected_base_sha)
    {
        return Err(WorktreeError::InvalidExistingPath(format!(
            "pool path {path} did not become task branch {target_branch} at {expected_base_sha}"
        )));
    }
    if let Some(worktree_parent) = Path::new(path).parent() {
        ensure_sibling_links(repo_root, worktree_parent);
    }
    Ok(())
}
