use super::{
    branch_head_sha, ensure_worktree_build_budget, exclude_from_time_machine, git, git_commands,
    kept_checkout, maybe_write_worktree_cargo_config, registered_branch_owner,
    registered_worktree_for_path, removal::forget_missing_checkout, remove_hydration_manifest,
    secure_worktree_parent, validate_existing_task_worktree, TaskWorktree, WorktreeError,
    WorktreesConfig,
};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use std::path::{Path, PathBuf};

mod cancel_loss;
pub use cancel_loss::{cancel_loss, CancelLoss};
pub mod launch_files;

/// A dangling replacement symlink is still an entry at the recorded checkout path.
pub fn task_checkout_is_missing(path: &str) -> bool {
    std::fs::symlink_metadata(path).is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
}

/// The checkout that holds this task branch. The branch is our own, so an earlier checkout of it
/// whose folder is gone was ours, too, and gives it up.
pub(super) fn live_branch_owner(repo_root: &str, branch: &str) -> Result<Option<String>, String> {
    let owner = registered_branch_owner(repo_root, branch)?;
    match owner
        .as_deref()
        .filter(|path| task_checkout_is_missing(path))
    {
        Some(path) => {
            let _ = forget_missing_checkout(repo_root, path);
            registered_branch_owner(repo_root, branch)
        }
        None => Ok(owner),
    }
}

/// Restore a missing checkout from its branch tip and flag it for hydration before prompting.
/// An existing directory is reusable only if it is registered for the recorded branch.
pub fn recreate_task_worktree_from_branch(
    worktree: &TaskWorktree,
    config: &WorktreesConfig,
) -> Result<TaskWorktree, WorktreeError> {
    let path = Path::new(&worktree.path);
    let parent = secure_worktree_parent(path)?;
    // A removal that core did not finish can have left the checkout, with its files, beside its path.
    kept_checkout::finish_interrupted_removal(&worktree.path).map_err(WorktreeError::Io)?;
    if !task_checkout_is_missing(&worktree.path) {
        validate_existing_task_worktree(worktree).map_err(WorktreeError::InvalidExistingPath)?;
        let mut worktree = worktree.clone();
        worktree.bind_git_and_protect()?;
        ensure_worktree_build_budget(&worktree, config).map_err(WorktreeError::Io)?;
        return Ok(worktree);
    }
    if branch_head_sha(&worktree.repo_root, &worktree.branch).is_none() {
        return Err(WorktreeError::Git(format!(
            "recorded branch {} does not resolve",
            worktree.branch
        )));
    }
    // Drop only this checkout's stale registration, not other missing worktrees.
    if let Some(registration) = registered_worktree_for_path(&worktree.repo_root, &worktree.path)
        .map_err(WorktreeError::Git)?
    {
        if registration.branch.as_deref() != Some(&worktree.branch)
            || !task_checkout_is_missing(&worktree.path)
        {
            return Err(WorktreeError::InvalidExistingPath(format!(
                "the checkout registration at {} no longer matches the missing worker checkout",
                worktree.path
            )));
        }
        git(
            &worktree.repo_root,
            &[
                "worktree",
                "remove",
                "--",
                &prefrontal_process::git_path_str(&worktree.path),
            ],
        )
        .map_err(WorktreeError::Git)?;
    }
    remove_hydration_manifest(&worktree.path);
    maybe_write_worktree_cargo_config(&worktree.repo_root, &parent);
    git_commands::add(
        &worktree.repo_root,
        &worktree.path,
        &["--no-guess-remote"],
        &worktree.branch,
    )?;
    let mut worktree = TaskWorktree {
        git_admin_id: None,
        ..worktree.clone()
    };
    worktree.seal_new_git_metadata()?;
    worktree.bind_git_and_protect()?;
    exclude_from_time_machine(&worktree.path);
    ensure_worktree_build_budget(&worktree, config).map_err(WorktreeError::Io)?;

    Ok(TaskWorktree {
        hydrated_paths: Vec::new(),
        hydration_errors: Vec::new(),
        hydration_pending: config.hydrate_enabled_for(&worktree.repo_root),
        ..worktree
    })
}

/// Parse the task's stored `worktree_json` into a `TaskWorktree` (None when the task has no
/// worktree, e.g. a non-mason task or a corrupt/absent value: a corrupt value is treated as
/// "no worktree" so finalize/discard still latch the task instead of stranding it).
pub fn parse_worktree(task: &ManagerTaskRecord) -> Option<crate::worktree::TaskWorktree> {
    let raw = task.worktree_json.as_deref()?;
    serde_json::from_str(raw).ok()
}

pub fn worktree_git_output(
    worktree: &crate::worktree::TaskWorktree,
    args: &[&str],
) -> Option<String> {
    read_worktree_git(worktree, args)
        .ok()
        .map(|output| output.trim().to_owned())
}

pub fn read_worktree_git(worktree: &TaskWorktree, args: &[&str]) -> Result<String, String> {
    // Do not invoke git merely to rediscover that a reclaimed or manually deleted worktree is
    // gone. Callers treat missing commit evidence as absent, so the filesystem fact is sufficient.
    if !Path::new(&worktree.path).is_dir() {
        return Err("checkout directory is missing".into());
    }
    let _git = crate::git_policy::worker::task_scope(worktree, &worktree.branch)?;
    crate::worktree::note_git_command(&worktree.path, args);
    let mut command = crate::git_policy::operation_command(
        Path::new(&worktree.path),
        "git".as_ref(),
        args[0].as_ref(),
    )?;
    command.args(args);
    let output = crate::worktree::run_core_git_command(command)?;
    if !output.status.success() {
        return Err(format!("git {} exited with {}", args[0], output.status));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub fn worktree_commits_ahead(worktree: &crate::worktree::TaskWorktree) -> Option<i64> {
    let range = format!("{}..HEAD", worktree.base_sha);
    worktree_git_output(worktree, &["rev-list", "--count", &range, "--"])?
        .parse()
        .ok()
}

/// The newest commit an attempt made itself past its dispatch base that the integration ref
/// (the repository's checked-out HEAD) does not contain yet, or `None` when every such commit
/// is already integrated or there is none. The task branch, the checkout's HEAD and the
/// reclaimed-delivery ref kept after reclaim deletes the branch are each checked, because any
/// of them can hold delivered work. Core's preservation commits do not count, as in
/// [`crate::worktree::attempt_commit_past_dispatch_base`]. An integrated newest commit means
/// its whole history up to the dispatch base is integrated too, so each tip needs one check.
pub fn unintegrated_attempt_commit(
    worktree: &crate::worktree::TaskWorktree,
    task_id: &str,
) -> Result<Option<String>, String> {
    use super::{git, is_preservation_commit_subject, is_worktree_commit_integrated};
    let mut tips = Vec::new();
    tips.extend(super::branch_head_sha(
        &worktree.repo_root,
        &worktree.branch,
    ));
    tips.extend(
        super::optional_commit(&worktree.repo_root, &super::reclaimed_delivery_ref(task_id))
            .map_err(|error| error.to_string())?,
    );
    if Path::new(&worktree.path).is_dir() {
        let _git = crate::git_policy::worker::task_scope(worktree, &worktree.branch)?;
        if let Ok(head) = git(&worktree.path, &["rev-parse", "--verify", "HEAD"]) {
            tips.push(head);
        }
    }
    tips.sort();
    tips.dedup();
    let exclude = format!("^{}", worktree.base_sha);
    for tip in &tips {
        // Topological order lists the tip before its ancestors even when commit dates tie.
        let log = git(
            &worktree.repo_root,
            &[
                "log",
                "--topo-order",
                "--format=%H%x1f%s",
                tip,
                &exclude,
                "--",
            ],
        )?;
        let newest = log
            .lines()
            .filter_map(|line| line.split_once('\x1f'))
            .find(|(_, subject)| !is_preservation_commit_subject(subject))
            .map(|(sha, _)| sha.to_string());
        if let Some(commit) =
            newest.filter(|commit| !is_worktree_commit_integrated(worktree, commit))
        {
            return Ok(Some(commit));
        }
    }
    Ok(None)
}

/// Use the filesystem spelling on Unix without requiring a planned path to exist yet:
/// resolve the nearest existing ancestor and keep the not-yet-created rest as written.
pub(super) fn resolve_checkout_path(path: &Path) -> PathBuf {
    #[cfg(unix)]
    for ancestor in path.ancestors() {
        if let Ok(resolved) = ancestor.canonicalize() {
            return match path.strip_prefix(ancestor) {
                Ok(rest) if !rest.as_os_str().is_empty() => resolved.join(rest),
                _ => resolved,
            };
        }
    }
    path.to_path_buf()
}

pub(super) fn same_filesystem_path(a: &Path, b: &Path) -> bool {
    match (resolved_path(a), resolved_path(b)) {
        (Some(a), Some(b)) => a == b,
        _ => a == b,
    }
}

/// Resolve symlinks in `path`. A removed checkout can't be resolved itself, so its
/// parent is resolved instead; Git records a worktree under the resolved path.
pub(super) fn resolved_path(path: &Path) -> Option<PathBuf> {
    std::fs::canonicalize(path).ok().or_else(|| {
        let parent = std::fs::canonicalize(path.parent()?).ok()?;
        Some(parent.join(path.file_name()?))
    })
}
