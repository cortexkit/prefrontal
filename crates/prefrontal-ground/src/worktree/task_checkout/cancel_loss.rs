use std::time::{Duration, Instant};

use super::{git_commands, TaskWorktree};

#[derive(Debug, serde::Serialize)]
pub struct CancelLoss {
    pub commits: u64,
    pub uncommitted: bool,
}

/// Count commits reachable only via the worker branch, plus changes Git sees
/// in its checkout. All probes share the caller's deadline.
pub fn cancel_loss(worktree: &TaskWorktree) -> Option<CancelLoss> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let git = |directory: &str, args: &[&str]| {
        let out = git_commands::git_raw_until(directory, args, deadline).ok()?;
        out.status.success().then_some(out.stdout)
    };
    let branch = worktree
        .branch
        .strip_prefix("refs/heads/")
        .unwrap_or(&worktree.branch);
    let refname = format!("refs/heads/{branch}");
    let checked_out = git(&worktree.path, &["symbolic-ref", "-q", "HEAD"])?;
    if std::str::from_utf8(&checked_out).ok()?.trim_end() != refname {
        return None;
    }
    let tip = git(
        &worktree.path,
        &["rev-parse", "--verify", "--end-of-options", &refname],
    )?;
    let tip = std::str::from_utf8(&tip).ok()?.trim_end();
    let dirty = git(
        &worktree.path,
        &[
            "--no-optional-locks",
            "status",
            "--porcelain=v1",
            "--untracked-files=normal",
        ],
    )?;

    let checkout = git_commands::git_raw_until(
        &worktree.repo_root,
        &["symbolic-ref", "-q", "HEAD"],
        deadline,
    )
    .ok()?;
    let detached = match checkout.status.code()? {
        0 => None,
        1 => {
            let head = git(&worktree.repo_root, &["rev-parse", "--verify", "HEAD"])?;
            Some(format!("^{}", std::str::from_utf8(&head).ok()?.trim_end()))
        }
        _ => return None,
    };
    // --branches matches short branch names. Put the detached HEAD exclusion
    // before --not, which reverses the polarity of the following refs.
    let exclude = format!("--exclude={branch}");
    let mut args = vec!["rev-list", "--count", tip];
    args.extend(detached.as_deref());
    args.extend(["--not", &exclude, "--branches", "--remotes", "--tags", "--"]);
    let count = git(&worktree.path, &args)?;
    Some(CancelLoss {
        commits: std::str::from_utf8(&count).ok()?.trim().parse().ok()?,
        uncommitted: !dirty.is_empty(),
    })
}
