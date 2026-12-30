use super::{
    configured_local_build_directory, core_commit_git_raw, git, git_failure,
    has_ignored_hydration_inventory, ignored_preservation_index_paths,
    meaningful_ignored_prefrontal_paths, pruned_ignored_leaves, read_hydration_manifest,
    refuse_unreadable_worker_paths, repository_commit_identity, select_preservation_tracked_with,
    select_preservation_untracked_with, unstage_preservation_ignored_paths,
    untracked_preservation_result, verify_reclaimable_status_with, with_worker_coauthors,
    worker_commit_coauthors, HydrationManifest, RetryGit, RetryPreservationControl, TaskWorktree,
    WipCommitOutcome,
};
use super::{skipped_preservation_report, RECLAIM_AUTOCOMMIT_SUBJECT};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReclaimPreservation {
    Retain,
    Release,
    Settled,
}

pub(super) struct PreservationInputs {
    pub(super) manifest: Option<HydrationManifest>,
    pub(super) configured_build: Option<String>,
}

impl PreservationInputs {
    pub(super) fn read(cwd: &str) -> Self {
        Self {
            manifest: read_hydration_manifest(cwd),
            configured_build: configured_local_build_directory(Path::new(cwd)),
        }
    }

    pub(super) fn verify_after_staging(
        &mut self,
        cwd: &str,
        accepted: &[PathBuf],
    ) -> Result<(), WipCommitOutcome> {
        // Staging or unstaging changes Git's answer about what's still ignored and untracked.
        let ignored = if has_ignored_hydration_inventory(self.manifest.as_ref()) {
            let leaves = pruned_ignored_leaves(cwd).map_err(|error| {
                WipCommitOutcome::Failed(format!("ignored Alfonso files: {error}"))
            })?;
            meaningful_ignored_prefrontal_paths(cwd, &leaves, &mut self.manifest)
                .map_err(WipCommitOutcome::Failed)?
        } else {
            Vec::new()
        };
        verify_reclaimable_status_with(cwd, accepted, &ignored, self.manifest.as_ref())
    }
}

/// Archive output before deleting the task branch. Call only from reclaim that checks whether
/// the delivery was integrated and has verified this execution's settlement in the store.
pub fn preserve_settled_checkout_before_removal(
    wt: &TaskWorktree,
    task_id: &str,
) -> Result<(), String> {
    let path = Path::new(&wt.path);
    if !path.is_dir()
        || matches!(
            path.join(".git").symlink_metadata(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound
        )
    {
        return Ok(());
    }
    let _git = crate::git_policy::worker::task_scope(wt, task_id)?;
    match commit_reclaim_changes(
        &wt.path,
        task_id,
        Some(&wt.base_sha),
        ReclaimPreservation::Settled,
    ) {
        WipCommitOutcome::Failed(error) => Err(error),
        WipCommitOutcome::SkippedUntracked(_) => {
            Err("untracked files appeared while checking the checkout for removal".into())
        }
        WipCommitOutcome::Clean | WipCommitOutcome::Committed(_) => Ok(()),
    }
}

pub(super) fn stage_preservation_paths(
    runner: &RetryGit<'_>,
    cwd: &str,
    paths: &[PathBuf],
) -> Result<(), String> {
    stage_paths(runner, cwd, paths, false)
}

fn stage_paths(
    runner: &RetryGit<'_>,
    cwd: &str,
    paths: &[PathBuf],
    force: bool,
) -> Result<(), String> {
    // Literal leaf pathspecs keep wildcard and leading-dash filenames from
    // broadening the preservation set back into an unbounded `git add -A`.
    for batch in paths.chunks(64) {
        if runner.index_lock.is_none() {
            runner
                .check_worker_index_lock(cwd)
                .map_err(|error| error.to_string())?;
        }
        let mut args = vec![OsStr::new("add")];
        if force {
            args.push(OsStr::new("--force"));
        }
        args.push(OsStr::new("--"));
        args.extend(batch.iter().map(|path| path.as_os_str()));
        runner.run(cwd, &args, false)?;
    }
    Ok(())
}

pub(super) fn commit_reclaim_changes(
    worktree_path: &str,
    task_id: &str,
    base_sha: Option<&str>,
    mode: ReclaimPreservation,
) -> WipCommitOutcome {
    // An open work item still owns untracked files that preservation skips, such as oversized
    // scratch files. Settlement or discard releases those files for removal, but only settlement
    // allows archiving ignored output because the task won't be continued from the saved tip.
    let release_untracked = mode != ReclaimPreservation::Retain;
    let control = RetryPreservationControl::new();
    let runner = RetryGit {
        control: &control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    let listing = match refuse_unreadable_worker_paths(&runner, worktree_path) {
        Ok(listing) => listing,
        Err(error) => return WipCommitOutcome::Failed(error),
    };
    let mut inputs = PreservationInputs::read(worktree_path);
    let (accepted, ignored_leaves) = match select_preservation_untracked_with(
        &runner,
        worktree_path,
        true,
        mode,
        &mut inputs,
        Some(listing),
    ) {
        Ok(selection) => selection,
        Err(error) => return WipCommitOutcome::Failed(error),
    };
    let mut tracked = match select_preservation_tracked_with(&runner, worktree_path, &inputs) {
        Ok(tracked) => tracked,
        Err(error) => return WipCommitOutcome::Failed(error),
    };
    let ignored_in_index = match ignored_preservation_index_paths(&runner, worktree_path, "HEAD") {
        Ok(ignored) => ignored,
        Err(error) => return WipCommitOutcome::Failed(error),
    };
    if !release_untracked {
        if let Err(error) = untracked_preservation_result(&control, worktree_path) {
            return WipCommitOutcome::Failed(error);
        }
    }
    let dirty = match git(worktree_path, &["status", "--porcelain"]) {
        Ok(v) => v,
        Err(e) => return WipCommitOutcome::Failed(format!("status: {e}")),
    };
    let ignored = match meaningful_ignored_prefrontal_paths(
        worktree_path,
        &ignored_leaves,
        &mut inputs.manifest,
    ) {
        Ok(v) => v,
        Err(e) => return WipCommitOutcome::Failed(e),
    };
    if dirty.trim().is_empty() && ignored.is_empty() && accepted.archived.is_empty() {
        return verify_reclaimable_status_with(
            worktree_path,
            &accepted.ordinary,
            &ignored,
            inputs.manifest.as_ref(),
        )
        .map_or_else(|refusal| refusal, |_| WipCommitOutcome::Clean);
    }
    #[cfg(all(test, unix))]
    tests::interrupt_before_staging();
    // Refuse before staging, so an unconfigured checkout keeps its original dirt.
    if let Err(error) = repository_commit_identity(worktree_path) {
        return WipCommitOutcome::Failed(error.message);
    }
    tracked.retain(|path| !ignored_in_index.contains(path));
    if let Err(e) = unstage_preservation_ignored_paths(&runner, worktree_path, &ignored_in_index)
        .and_then(|_| stage_preservation_paths(&runner, worktree_path, &tracked))
        .and_then(|_| stage_preservation_paths(&runner, worktree_path, &accepted.ordinary))
        .and_then(|_| stage_paths(&runner, worktree_path, &accepted.archived, true))
    {
        return WipCommitOutcome::Failed(format!("add: {e}"));
    }
    let staged = git(worktree_path, &["diff", "--cached", "--quiet"]).is_err();
    if staged {
        if let Err(error) = runner.check_worker_index_lock(worktree_path) {
            return WipCommitOutcome::Failed(format!("commit: {error}"));
        }
        let tip = match runner.text(worktree_path, &["rev-parse", "HEAD"]) {
            Ok(tip) => tip,
            Err(error) => return WipCommitOutcome::Failed(error),
        };
        let coauthors = worker_commit_coauthors(worktree_path, base_sha, &tip);
        match core_commit_git_raw(
            worktree_path,
            &[
                "commit",
                "--no-verify",
                "-m",
                &with_worker_coauthors(
                    preservation_commit_message(task_id, "reclaim", None, &[]),
                    &coauthors,
                ),
            ],
        ) {
            Ok(output) if output.status.success() => {}
            Ok(output) => {
                return WipCommitOutcome::Failed(format!("commit: {}", git_failure(&output)))
            }
            Err(error) => return WipCommitOutcome::Failed(format!("commit: {error}")),
        }
    }
    let verified = if release_untracked {
        // Every tracked edit must be in the saved tip before the checkout is removed.
        git(
            worktree_path,
            &["diff", "--quiet", "--ignore-submodules=none", "HEAD", "--"],
        )
        .map(|_| ())
        .map_err(WipCommitOutcome::Failed)
    } else {
        inputs.verify_after_staging(worktree_path, &accepted.ordinary)
    };
    if let Err(refusal) = verified {
        return refusal;
    }
    if !staged {
        return WipCommitOutcome::Clean;
    }
    match git(worktree_path, &["rev-parse", "HEAD"]) {
        Ok(sha) => WipCommitOutcome::Committed(sha.trim().to_string()),
        Err(_) => WipCommitOutcome::Committed(String::new()),
    }
}

/// The worker's branch can be pushed to a public repository, so the message names
/// only paths inside the repository, never the folder of this computer.
pub(super) fn preservation_commit_message(
    task_id: &str,
    reason: &str,
    details: Option<&str>,
    skipped: &[String],
) -> String {
    let mut message = format!("{RECLAIM_AUTOCOMMIT_SUBJECT}\n\nTask: {task_id}\n\nThese changes were saved automatically and have not been reviewed.");
    if let Some(details) = details {
        message.push_str(&format!("\n\n{details}"));
    }
    if !skipped.is_empty() {
        message.push_str("\n\nNot in this commit:\n");
        message.push_str(&skipped_preservation_report(skipped, "\n"));
    }
    message.push_str(&format!("\n\nAlfonso-Preserved: {reason}"));
    message
}

#[cfg(test)]
pub(super) mod test_counts {
    use std::{cell::Cell, ffi::OsStr};

    #[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
    pub struct Counts {
        pub ignored_listings: usize,
        pub tracked_listings: usize,
        pub manifest_reads: usize,
        pub manifest_writes: usize,
    }

    thread_local! {
        static COUNTS: Cell<Counts> = Cell::new(Counts::default());
    }

    pub fn note(update: impl FnOnce(&mut Counts)) {
        COUNTS.with(|counts| {
            let mut current = counts.get();
            update(&mut current);
            counts.set(current);
        });
    }

    pub fn listing(args: &[&OsStr]) {
        if args == super::super::IGNORED_DIRECTORY_LISTING.map(OsStr::new) {
            note(|counts| counts.ignored_listings += 1);
        } else if args == [OsStr::new("ls-files"), OsStr::new("-z")] {
            note(|counts| counts.tracked_listings += 1);
        }
    }

    #[cfg(unix)]
    pub fn take() -> Counts {
        COUNTS.with(|counts| counts.take())
    }
}

#[cfg(all(test, unix))]
#[path = "reclaim_preservation_tests.rs"]
mod tests;
