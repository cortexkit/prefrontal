use super::git_commands::git_raw_with_input_until;
use super::{git, git_failure, is_full_sha, Refusal, WorktreeError, CORE_GIT_TIMEOUT};
use std::collections::{BTreeSet, HashSet};
use std::time::Instant;

/// The top of the checkout that holds this folder. A computer without a usable Git
/// answers with an error of its own kind, because a caller that needs nothing from
/// Git can go on without it, but not with a repository that Git couldn't read.
pub fn repository_root(directory: &str) -> Result<String, WorktreeError> {
    git(directory, &["rev-parse", "--show-toplevel"]).map_err(|error| {
        if prefrontal_process::Command::default_git_can_start() {
            WorktreeError::Git(error)
        } else {
            WorktreeError::GitUnavailable(error)
        }
    })
}

/// The top of the checkout this folder is in, where workers' paths start and their
/// checkouts copy files from. A project's folder can be a subfolder of it. A folder
/// that is the top itself, or is in no checkout, is returned as it is written.
pub fn checkout_top(folder: &str) -> String {
    if prefrontal_core::stored_path::resolve_stored_path(folder)
        .join(".git")
        .exists()
    {
        return folder.to_owned();
    }
    repository_root(folder).unwrap_or_else(|_| folder.to_owned())
}

pub fn repository_head_sha(directory: &str) -> Result<String, WorktreeError> {
    repository_ref_sha(directory, "HEAD")
}

/// Whether this folder is in a repository that has no commit on any branch yet.
pub fn repository_has_no_commit(directory: &str) -> bool {
    repository_head_sha(directory).is_err()
        && super::branch_tips(directory).is_ok_and(|tips| tips.is_empty())
}

pub fn repository_ref_sha(directory: &str, reference: &str) -> Result<String, WorktreeError> {
    repository_ref_sha_at_root(&repository_root(directory)?, reference)
}

/// Verify that the reference names a commit without discovering the checkout root.
/// The supplied directory can be the root or a subdirectory of the checkout.
pub fn repository_ref_sha_at_root(
    directory: &str,
    reference: &str,
) -> Result<String, WorktreeError> {
    resolve_task_base_sha(directory, Some(reference))
}

/// The repository that holds the project folder of a launch. A project can be any
/// folder, so say what a coding worker needs instead of passing on Git's own words.
pub(super) fn launch_repository(directory: &str) -> Result<String, WorktreeError> {
    git(directory, &["rev-parse", "--show-toplevel"]).map_err(|error| {
        WorktreeError::Git(if error.contains("not a git repository") {
            format!("{directory} isn't a Git repository, and a coding worker needs one: it gets its own checkout of the last commit. If the person agrees, run `git init` there and commit the files, then launch again. Or do this work yourself.")
        } else if error.contains("(os error 2)") || error.contains("program not found") {
            format!("Git isn't installed on this computer, and a coding worker can't work without it. Ask the person to install it, or do this work yourself. ({error})")
        } else {
            error
        })
    })
}

pub(super) fn resolve_task_base_sha(
    repo_root: &str,
    base_ref: Option<&str>,
) -> Result<String, WorktreeError> {
    let Some(reference) = base_ref else {
        return git(repo_root, &["rev-parse", "HEAD"]).map_err(|error| {
            WorktreeError::Git(if error.contains("unknown revision") {
                format!("the repository at {repo_root} has no commit yet, and a coding worker starts from one. Commit the files first, then launch again.")
            } else {
                error
            })
        });
    };
    let reference = reference.trim();
    crate::git_input::refuse_option(reference, "worktree base ref").map_err(WorktreeError::Git)?;
    if reference.is_empty() {
        return Err(WorktreeError::Git(
            "worktree base ref cannot be empty".to_string(),
        ));
    }
    git(
        repo_root,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{reference}^{{commit}}"),
        ],
    )
    .map_err(|error| {
        WorktreeError::Git(format!(
            "worktree base ref {reference:?} does not resolve to a commit in {repo_root}: {error}. \
             If the commit is in another repository, launch again with root set to that repository's checkout."
        ))
    })
}

/// Which of `commits` are part of at least one of `tips`. A name that isn't the full id
/// of a commit in this repository is left out. It takes two Git processes however many
/// commits there are, so that a caller with hundreds of them answers in time.
pub fn commits_on_any<'a>(
    repo_path: &str,
    commits: impl IntoIterator<Item = &'a str>,
    tips: &[(String, String)],
) -> Result<HashSet<String>, Refusal> {
    let commits: BTreeSet<&str> = commits
        .into_iter()
        .filter(|name| is_full_sha(name))
        .collect();
    if commits.is_empty() || tips.is_empty() {
        return Ok(HashSet::new());
    }
    let run = |args: &[&str], lines: String| {
        let deadline = Instant::now() + CORE_GIT_TIMEOUT;
        let output = git_raw_with_input_until(repo_path, args, lines.as_bytes(), deadline)?;
        if !output.status.success() {
            return Err(Refusal::new(
                "ancestry_check_failed",
                format!("git {} failed: {}", args[0], git_failure(&output)),
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    };
    let lines = |prefix: &str, names: &mut dyn Iterator<Item = &str>| {
        names
            .map(|name| format!("{prefix}{name}\n"))
            .collect::<String>()
    };
    let known = run(
        &["cat-file", "--batch-check=%(objectname) %(objecttype)"],
        lines("", &mut commits.iter().copied()),
    )?;
    let mut found: HashSet<String> = known
        .lines()
        .filter_map(|line| line.strip_suffix(" commit"))
        .map(str::to_owned)
        .collect();
    if found.is_empty() {
        return Ok(found);
    }
    // Lists the commits themselves and their ancestors, without everything that a tip has.
    let wanted = lines("", &mut found.iter().map(String::as_str))
        + &lines("^", &mut tips.iter().map(|(_, tip)| tip.as_str()));
    for outside in run(&["rev-list", "--stdin"], wanted)?.lines() {
        found.remove(outside);
    }
    Ok(found)
}
