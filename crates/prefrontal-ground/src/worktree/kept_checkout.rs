//! Delete a worker's checkout only while it holds nothing beyond what core kept from it.
//!
//! Keeping the work and deleting the folder are separate steps, and nothing stops a person's
//! editor from saving into the folder between them. So the state is recorded before the work is
//! kept, and compared again right before the files go. Preserving work only removes entries from
//! that state (a commit makes them clean), so any entry that is new or different is a later save.

use super::{
    checkout_lock::CheckoutOperation,
    git, git_failure, is_authored_reclaim_path, local_branch_ref_is_missing,
    node_hydration::RemovalLease,
    package_sets::{self, Offer},
    prepare, registered_branch_owner,
    removal::{forget_missing_checkout, prepare_checkout_removal, prepare_checkout_removal_except},
    run_core_git_command, task_branch_tip_for_cleanup, task_checkout_is_missing, TaskWorktree,
    WorktreesConfig,
};
use crate::git_policy::worker::WorkerGit;
use prefrontal_process::git_relative_key;
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

const IGNORED: [u8; 2] = *b"!!";
pub const LATE_CARRIED_FILE: &str = "checkout_changed_during_removal: carried file ";

fn is_carried_path(path: &Path) -> bool {
    crate::internal_docs::CARRIED_ROOTS
        .iter()
        .any(|root| path.starts_with(root))
}

/// Enough of a file's metadata to notice a save, without reading files that can be large. Moving
/// the checkout or committing its files changes none of it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Stamp {
    size: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    inode_and_change: (u64, i64, i64),
}

impl Stamp {
    fn of(metadata: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            size: metadata.len(),
            modified: metadata.modified().ok(),
            #[cfg(unix)]
            inode_and_change: (metadata.ino(), metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

/// Git's two-letter status code of each changed path, and its file. `None` means there is none.
type Files = BTreeMap<PathBuf, ([u8; 2], Option<Stamp>)>;

/// What a worker's checkout and branch held when core kept its work.
pub struct KeptCheckout<'a> {
    worktree: &'a TaskWorktree,
    files: Result<Files, String>,
    branch_tip: Option<String>,
    package_sets: bool,
}

impl<'a> KeptCheckout<'a> {
    /// Call before saving anything from the checkout, so a save during that work is noticed, too.
    pub fn observe(worktree: &'a TaskWorktree) -> Self {
        let files = finish_interrupted_removal(&worktree.path).and_then(|()| {
            let root = Path::new(&worktree.path);
            if !root.join(".git").exists() {
                return Ok(Files::new());
            }
            let worker = WorkerGit::from_task(worktree, &worktree.branch)?;
            worker.validate()?;
            changed_files(&worker, root, "--ignore-submodules=none")
        });
        Self {
            worktree,
            files,
            branch_tip: task_branch_tip_for_cleanup(worktree).ok().flatten(),
            package_sets: false,
        }
    }

    /// The commit that core kept for the task. The branch is deleted only while it is still there.
    pub fn with_branch_tip(mut self, tip: Option<String>) -> Self {
        self.branch_tip = tip;
        self
    }

    pub fn worktree(&self) -> &'a TaskWorktree {
        self.worktree
    }

    pub fn with_package_sets(mut self, config: &WorktreesConfig) -> Self {
        self.package_sets = package_sets::enabled(&self.worktree.repo_root, config);
        self
    }

    fn refuse_later_changes(&self, now: &Files) -> Result<(), String> {
        let kept = self.files.as_ref().map_err(Clone::clone)?;
        match now
            .iter()
            .find(|(path, state)| kept.get(path.as_path()) != Some(*state))
        {
            None => Ok(()),
            Some((path, (code, _))) if *code == IGNORED && is_carried_path(path) => Err(format!(
                "{LATE_CARRIED_FILE}{} in {}",
                path.display(),
                self.worktree.path
            )),
            Some((path, _)) => Err(self.changed(&path.display().to_string())),
        }
    }

    fn changed(&self, what: &str) -> String {
        format!(
            "checkout_changed_during_removal: {what} in {} changed after its work was kept, so the checkout stays until that change is kept, too",
            self.worktree.path
        )
    }

    /// Delete the folder and its registration in `repo`, or leave the folder where it was.
    pub(super) fn remove(&self, repo: &str, lease: Option<&RemovalLease>) -> Result<(), String> {
        let path = Path::new(&self.worktree.path);
        let worker = WorkerGit::from_task(self.worktree, &self.worktree.branch)?;
        worker.validate()?;
        // Read these before the status. A difference found later is then either in the status
        // or newer than it.
        let submodules = submodule_files(&worker, path)?;
        let now = changed_files(&worker, path, "--ignore-submodules=none")?;
        self.refuse_later_changes(&now)?;
        let offer = lease
            .filter(|_| self.package_sets)
            .and_then(|lease| Offer::inspect(path, Path::new(repo), lease));
        let excluded = offer
            .as_ref()
            .map_or(&[][..], |offer| offer.paths.as_slice());
        // Git's final check does not see ignored reports and scripts. Check again after
        // moving the folder, even if the first walk saw nothing to keep.
        let aside = sibling(&self.worktree.path, MOVED_ASIDE);
        std::fs::rename(path, &aside)
            .map_err(|error| format!("move {} aside: {error}", path.display()))?;
        // An editor that still names the old folder can't reach these files any more.
        let unchanged = changed_files(&worker, &aside, "--ignore-submodules=all")
            .and_then(|now| self.refuse_later_changes(&now))
            .and_then(|()| {
                if submodule_files(&worker, &aside)? == submodules {
                    Ok(())
                } else {
                    Err(self.changed("a submodule"))
                }
            })
            .and_then(|()| prepare_checkout_removal_except(&aside, excluded))
            .and_then(|()| lease.map_or(Ok(()), RemovalLease::invalidate_receipt))
            .and_then(|()| forget_missing_checkout(repo, &self.worktree.path));
        if let Err(error) = unchanged {
            return Err(match std::fs::rename(&aside, path) {
                Ok(()) => error,
                Err(back) => format!(
                    "{error}; the checkout is now at {}: {back}",
                    aside.display()
                ),
            });
        }
        let checked = sibling(&self.worktree.path, CHECKED);
        std::fs::rename(&aside, &checked)
            .map_err(|error| format!("rename {}: {error}", aside.display()))?;
        if let Some(offer) = offer {
            let count = offer.paths.len();
            if offer.park(&checked).len() != count {
                prepare_checkout_removal(&checked)?;
            }
        }
        std::fs::remove_dir_all(&checked)
            .map_err(|error| format!("delete {}: {error}", checked.display()))
    }

    pub(super) fn delete_branch(&self) -> Result<(), String> {
        delete_branch_at(
            &self.worktree.repo_root,
            &self.worktree.branch,
            self.branch_tip.as_deref(),
        )
    }
}

/// Delete a task branch only while it is at `kept`, the commit that stays reachable without it.
/// A later commit on it then keeps its branch. `git branch -D` can't compare the commit.
pub(super) fn delete_branch_at(repo: &str, branch: &str, kept: Option<&str>) -> Result<(), String> {
    if local_branch_ref_is_missing(repo, branch) {
        prepare::forget_kept_changes(repo, branch);
        return Ok(());
    }
    let kept =
        kept.ok_or_else(|| format!("branch {branch} has no kept commit, so it was not deleted"))?;
    // Unlike `git branch -D`, `update-ref` deletes a branch that is checked out somewhere.
    if let Some(owner) = registered_branch_owner(repo, branch)? {
        return Err(format!(
            "branch {branch} is checked out at {owner}, so it was not deleted"
        ));
    }
    git(
        repo,
        &["update-ref", "-d", &format!("refs/heads/{branch}"), kept],
    )
    .map(|_| prepare::forget_kept_changes(repo, branch))
}

/// A checkout that is moved aside to be looked at once more. Its files may be the only copy.
const MOVED_ASIDE: &str = "moved-aside";
/// A checkout that was looked at after the move. Only its deletion is left to do.
const CHECKED: &str = "deleting";

fn sibling(path: &str, suffix: &str) -> PathBuf {
    PathBuf::from(format!("{path}.{suffix}"))
}

/// Whether a folder's name says that a removal has it, or left it when core stopped.
pub fn is_half_removed(name: &str) -> bool {
    [MOVED_ASIDE, CHECKED].iter().any(|suffix| {
        name.strip_suffix(suffix)
            .is_some_and(|rest| rest.ends_with('.'))
    })
}

/// Core can stop at any point of a removal. Put back a checkout that was moved but not checked
/// yet, and finish deleting one that was.
pub fn finish_interrupted_removal(path: &str) -> Result<(), String> {
    let (aside, checked) = (sibling(path, MOVED_ASIDE), sibling(path, CHECKED));
    if !aside.exists() && !checked.exists() {
        return Ok(());
    }
    // These folders are also there while another thread removes this checkout.
    let _operation = CheckoutOperation::claim(path)?;
    if checked.exists() {
        prepare_checkout_removal(&checked)?;
        std::fs::remove_dir_all(&checked)
            .map_err(|error| format!("delete {}: {error}", checked.display()))?;
    }
    if aside.exists() && task_checkout_is_missing(path) {
        std::fs::rename(&aside, path)
            .map_err(|error| format!("move {} back: {error}", aside.display()))?;
    }
    Ok(())
}

fn changed_files(worker: &WorkerGit, root: &Path, submodules: &str) -> Result<Files, String> {
    let output = read(
        worker,
        root,
        &[
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--ignored=matching",
            "--no-renames",
            submodules,
            "-z",
        ],
    )?;
    let mut files = Files::new();
    for record in output.split(|byte| *byte == 0).filter(|r| !r.is_empty()) {
        let [index, disk, b' ', name @ ..] = record else {
            return Err("git status: unexpected record".into());
        };
        let name = super::platform::git_path(name).map_err(|error| error.to_string())?;
        record_files(root, [*index, *disk], Path::new(name), &mut files)?;
    }
    Ok(files)
}

/// Add the files at `relative`, and every file below it if it is a folder. Git names only the
/// folder of a submodule, of a repository inside the checkout, and of most ignored files.
fn record_files(
    root: &Path,
    code: [u8; 2],
    relative: &Path,
    files: &mut Files,
) -> Result<(), String> {
    let path = root.join(relative);
    let failed = |error: std::io::Error| format!("read {}: {error}", path.display());
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => Some(metadata),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            None
        }
        Err(error) => return Err(failed(error)),
    };
    let is_folder = metadata.as_ref().is_some_and(|metadata| metadata.is_dir());
    // Build output and other ignored files are no work to keep, except a worker's own documents.
    if code == IGNORED {
        let mut name = git_relative_key(&relative.to_string_lossy()).into_owned();
        if is_folder && !name.ends_with('/') {
            name.push('/');
        }
        let carried_ancestor = is_folder
            && crate::internal_docs::CARRIED_ROOTS
                .iter()
                .any(|root| Path::new(root).starts_with(relative));
        if !is_authored_reclaim_path(&name) && !is_carried_path(relative) && !carried_ancestor {
            return Ok(());
        }
    }
    if is_folder {
        for entry in std::fs::read_dir(&path).map_err(failed)? {
            let name = entry.map_err(failed)?.file_name();
            record_files(root, code, &relative.join(name), files)?;
        }
        return Ok(());
    }
    // A file that was only deleted on disk leaves nothing to lose, and preparing a checkout for
    // removal on Windows deletes its links.
    if metadata.is_some() || code != *b" D" {
        files.insert(
            relative.to_path_buf(),
            (code, metadata.as_ref().map(Stamp::of)),
        );
    }
    Ok(())
}

/// Every file inside the checkout's submodules. Git can't read a submodule's status once the
/// checkout has moved, because the submodule's configuration names its folder.
fn submodule_files(worker: &WorkerGit, root: &Path) -> Result<Files, String> {
    let mut files = Files::new();
    // Spare most checkouts a listing of their whole index.
    if !root.join(".gitmodules").exists() && !worker.admin().join("modules").exists() {
        return Ok(files);
    }
    let index = read(worker, root, &["ls-files", "--stage", "-z"])?;
    for record in index
        .split(|byte| *byte == 0)
        .filter(|record| record.starts_with(b"160000 "))
    {
        let Some(tab) = record.iter().position(|byte| *byte == b'\t') else {
            return Err("git ls-files: unexpected record".into());
        };
        let name =
            super::platform::git_path(&record[tab + 1..]).map_err(|error| error.to_string())?;
        record_files(root, *b"  ", Path::new(name), &mut files)?;
    }
    Ok(files)
}

fn read(worker: &WorkerGit, root: &Path, args: &[&str]) -> Result<Vec<u8>, String> {
    let mut command = worker.command_in(root, OsStr::new("git"), OsStr::new(args[0]))?;
    command.args(args);
    let output = run_core_git_command(command)?;
    if !output.status.success() {
        return Err(format!("git {}: {}", args[0], git_failure(&output)));
    }
    Ok(output.stdout)
}
