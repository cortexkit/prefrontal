//! Keeps the changed files that preparation found in a checkout, before it puts them back.
//!
//! Setup can run for minutes in a checkout that a person has open. A status before and after
//! shows that a file changed, not who changed it, so the changed versions have to stay
//! available. Each task has one ref for them. Its commit holds the files as they lay there;
//! the second parent holds the index, and a third one what an earlier preparation of the same
//! task kept.

use super::{marker, prepare_git, run_prepare_git};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};

/// The files that were put back, beside the preparation record. A dependency install and the
/// setup commands are two preparations, and only the last one's text reaches the worker.
const PUT_BACK: &str = "alfonso-prepare-put-back.json";

/// A task's branch is `alfonso/task/<task id>-<title>`. A checkout prepared in advance belongs
/// to no task yet, so its own branch stands in until a task takes it over.
fn reference(branch: &str) -> String {
    let name = match branch.strip_prefix("alfonso/task/") {
        Some(task) => task.split('-').next().unwrap_or(task),
        None => branch.strip_prefix("alfonso/").unwrap_or(branch),
    };
    format!("refs/alfonso/preparation/{name}")
}

/// What to undo if the files can't be put back after all. The commit stays in any case: Git may
/// have put back some of them.
pub(super) struct Kept {
    record: PathBuf,
    before: Option<Vec<u8>>,
}

impl Kept {
    pub(super) fn not_put_back(self) {
        let _ = match self.before {
            Some(before) => std::fs::write(self.record, before),
            None => std::fs::remove_file(self.record),
        };
    }
}

/// Commit the versions of `paths` in the checkout and in its index, touching neither.
/// `pathspecs` holds the same paths, each ended by a NUL.
pub(super) fn keep(
    root: &Path,
    branch: &str,
    head: &str,
    paths: &[OsString],
    pathspecs: &[u8],
) -> Result<Kept, String> {
    if let Some(path) = paths.iter().find(|path| hides_other_files(root, path)) {
        return Err(format!(
            "putting back {} would remove files that Git doesn't know",
            path.to_string_lossy()
        ));
    }
    let marker = marker(root)?;
    let index = PrivateIndex::copy(&marker.with_file_name("index"))?;
    let git = |args: &[&str], input: Option<&[u8]>| -> Result<String, String> {
        let output = run_prepare_git(root, args, input, |command| {
            command.env(
                "GIT_INDEX_FILE",
                prefrontal_process::git_path(&index.0).as_os_str(),
            );
            let [(_, name), (_, email)] = crate::worktree::FALLBACK_COMMIT_IDENTITY;
            for (key, value) in [
                ("GIT_AUTHOR_NAME", name),
                ("GIT_COMMITTER_NAME", name),
                ("GIT_AUTHOR_EMAIL", email),
                ("GIT_COMMITTER_EMAIL", email),
            ] {
                command.env(key, value);
            }
        })?;
        Ok(String::from_utf8_lossy(&output).trim().to_owned())
    };
    let reference = reference(branch);
    let earlier = git(
        &["for-each-ref", "--format=%(objectname)", &reference],
        None,
    )?;
    let staged = git(&["write-tree"], None)?;
    git(
        &["update-index", "--add", "--remove", "-z", "--stdin"],
        Some(pathspecs),
    )?;
    let found = git(&["write-tree"], None)?;
    let staged = git(
        &[
            "commit-tree",
            &staged,
            "-p",
            head,
            "-m",
            "Staged files after preparation",
        ],
        None,
    )?;
    let mut commit = vec![
        "commit-tree",
        &found,
        "-m",
        "Changed files after preparation",
        "-p",
        head,
        "-p",
        &staged,
    ];
    if !earlier.is_empty() {
        commit.extend(["-p", earlier.as_str()]);
    }
    let kept = git(&commit, None)?;
    // Only zeros as the old value mean that the ref must not exist yet.
    let expected = if earlier.is_empty() {
        "0".repeat(kept.len())
    } else {
        earlier
    };
    git(&["update-ref", &reference, &kept, &expected], None)?;

    let record = marker.with_file_name(PUT_BACK);
    let before = std::fs::read(&record).ok();
    let mut names = put_back(before.as_deref());
    for path in paths {
        let name = path.to_string_lossy().into_owned();
        if !names.contains(&name) {
            names.push(name);
        }
    }
    std::fs::write(
        &record,
        serde_json::to_vec(&names).map_err(|error| error.to_string())?,
    )
    .map_err(|error| error.to_string())?;
    Ok(Kept { record, before })
}

fn put_back(record: Option<&[u8]>) -> Vec<String> {
    record
        .and_then(|bytes| serde_json::from_slice(bytes).ok())
        .unwrap_or_default()
}

/// Where a tracked file was replaced by a folder, or its folder by a file, Git removes whatever
/// is there to put the tracked file back. A submodule's folder stays as it is.
fn hides_other_files(root: &Path, path: &OsStr) -> bool {
    let is = |path: &Path, dir: bool| {
        std::fs::symlink_metadata(root.join(path)).is_ok_and(|entry| entry.is_dir() == dir)
    };
    let path = Path::new(path);
    if is(path, true) {
        return std::fs::symlink_metadata(root.join(path).join(".git")).is_err();
    }
    path.ancestors()
        .skip(1)
        .filter(|folder| !folder.as_os_str().is_empty())
        .any(|folder| is(folder, false))
}

/// A copy of the checkout's index that Git may write to.
struct PrivateIndex(PathBuf);

impl PrivateIndex {
    fn copy(index: &Path) -> Result<Self, String> {
        let copy = Self(index.with_file_name(format!(
            "alfonso-prepare-index-{}-{}",
            std::process::id(),
            crate::worktree::next_hydrate_nonce()
        )));
        let copied = || -> std::io::Result<()> {
            // Git distrusts entries as new as the index. With a newer time on the copy, it
            // would miss a change of the same length made right after the index was written.
            let modified = std::fs::metadata(index)?.modified()?;
            std::fs::copy(index, &copy.0)?;
            std::fs::OpenOptions::new()
                .write(true)
                .open(&copy.0)?
                .set_modified(modified)
        };
        copied().map_err(|error| format!("copy the Git index: {error}"))?;
        Ok(copy)
    }
}

impl Drop for PrivateIndex {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// What the worker is told about the files that preparation put back in its checkout.
pub(super) fn notice(root: &Path, branch: &str) -> Option<String> {
    let record = std::fs::read(marker(root).ok()?.with_file_name(PUT_BACK)).ok()?;
    let paths = put_back(Some(&record));
    let reference = reference(branch);
    let kept = prepare_git(root, ["for-each-ref", &reference]).ok()?;
    (!paths.is_empty() && !kept.is_empty()).then(|| {
        format!(
            "Preparation left changes in these tracked files, and they were put back: {}. The changed versions are kept in Git at {reference}.",
            paths.join(", ")
        )
    })
}

/// A task took over a checkout that was prepared in advance: what that preparation kept is now
/// the task's.
pub(in crate::worktree) fn hand_over(
    repo: &str,
    checkout: &str,
    pool_branch: &str,
    task_branch: &str,
) {
    let recorded = marker(Path::new(checkout)).is_ok_and(|at| at.with_file_name(PUT_BACK).exists());
    if !recorded {
        return;
    }
    let from = reference(pool_branch);
    let moved = crate::worktree::git(repo, &["for-each-ref", "--format=%(objectname)", &from])
        .and_then(|kept| match kept.trim() {
            "" => Ok(String::new()),
            kept => crate::worktree::git(repo, &["update-ref", &reference(task_branch), kept]),
        });
    match moved {
        Ok(_) => forget(repo, pool_branch),
        Err(error) => eprintln!(
            "[{}] WARN: {from} wasn't moved to the task: {error}",
            prefrontal_core::MODULE_ID
        ),
    }
}

/// The branch is gone, and with it the need for what preparation kept for it. Most branches have
/// no such ref, which is no error worth a word.
pub(in crate::worktree) fn forget(repo: &str, branch: &str) {
    let _ = crate::worktree::git(
        repo,
        &["update-ref", "--no-deref", "-d", &reference(branch)],
    );
}
