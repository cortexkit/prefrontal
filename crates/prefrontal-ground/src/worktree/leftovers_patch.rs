//! The patch that keeps a finished worker's uncommitted edits after its checkout is deleted.

use super::{authored_reclaim_leftovers, git_failure, git_raw, task_git_scope, TaskWorktree};
use std::path::{Path, PathBuf};

/// File name of the patch that preserves a terminal task's uncommitted leftovers when its
/// worktree is reclaimed. It sits in the task-output directory beside the task's transcript.
pub fn leftovers_patch_file_name(task_id: &str) -> String {
    format!("{task_id}{}", crate::task_output::LEFTOVERS_PATCH_SUFFIX)
}

/// Whether the checkout holds tracked changes that `git diff HEAD` leaves out: a staged version
/// that differs from the file on disk (the diff has only the one on disk), an unresolved merge,
/// or a submodule with changes of its own (the diff has at most the name of its commit).
pub fn patch_omits_changes(worktree: &TaskWorktree) -> Result<bool, String> {
    let _git = task_git_scope(worktree, &worktree.branch)?;
    let status = git_raw(
        &worktree.path,
        &[
            "status",
            "--porcelain=v2",
            "--untracked-files=normal",
            "--ignore-submodules=none",
            "--no-renames",
            "-z",
        ],
    )
    .map_err(|refusal| format!("git status: {}", refusal.message))?;
    if !status.status.success() {
        return Err(format!("git status: {}", git_failure(&status)));
    }
    // `1 XY sub ...` is a changed entry: X compares the index with HEAD, Y the file on disk with
    // the index, `.` means unchanged, and `sub` starts with S for a submodule. `u` is unmerged.
    Ok(status
        .stdout
        .split(|byte| *byte == 0)
        .any(|record| match record {
            [b'1', b' ', index, disk, b' ', submodule, ..] => {
                (*index != b'.' && *disk != b'.') || *submodule == b'S'
            }
            [b'u', ..] => true,
            _ => false,
        }))
}

/// Save a worktree's uncommitted state before removal: `git diff HEAD --binary` for tracked
/// changes, then a commented listing of the untracked and ignored authored paths, whose
/// contents a diff against HEAD does not carry. Returns the written file.
pub fn save_worktree_leftovers_patch(
    worktree: &TaskWorktree,
    output_dir: &Path,
    task_id: &str,
) -> Result<PathBuf, String> {
    let _git = task_git_scope(worktree, task_id)?;
    let diff = git_raw(&worktree.path, &["diff", "HEAD", "--binary"])
        .map_err(|refusal| format!("git diff HEAD: {}", refusal.message))?;
    if !diff.status.success() {
        return Err(format!("git diff HEAD: {}", git_failure(&diff)));
    }
    let leftovers = authored_reclaim_leftovers(&worktree.path, &worktree.repo_root)?;
    let mut body = format!(
        "# Uncommitted leftovers of task {task_id}, saved before its worktree was reclaimed.\n# worktree: {}\n# branch: {}\n",
        worktree.path, worktree.branch
    )
    .into_bytes();
    // Git treats a file without a NUL byte as text whatever its encoding, so the diff can hold
    // bytes that aren't UTF-8. They must reach the patch unchanged, or it can't restore the file.
    body.extend_from_slice(&diff.stdout);
    let untracked = leftovers
        .iter()
        .filter(|entry| entry.code == "??" || entry.code == "!!")
        .collect::<Vec<_>>();
    if !untracked.is_empty() {
        body.extend_from_slice(b"\n# Untracked or ignored paths (contents not included):\n");
        for entry in untracked {
            body.extend_from_slice(format!("# {} {}\n", entry.code, entry.path).as_bytes());
        }
    }
    std::fs::create_dir_all(output_dir)
        .map_err(|error| format!("create {}: {error}", output_dir.display()))?;
    let target = output_dir.join(leftovers_patch_file_name(task_id));
    let temporary = output_dir.join(format!(
        ".{}.{}.tmp",
        leftovers_patch_file_name(task_id),
        std::process::id()
    ));
    crate::tracked_io::write(
        prefrontal_core::write_ledger::Domain::PreservationGit,
        task_id,
        &temporary,
        body,
    )
    .map_err(|error| format!("write {}: {error}", temporary.display()))?;
    std::fs::rename(&temporary, &target).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        format!("rename to {}: {error}", target.display())
    })?;
    Ok(target)
}
