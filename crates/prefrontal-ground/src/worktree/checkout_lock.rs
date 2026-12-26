use super::{
    branch_head_sha, git, git_discovery, linked_registration, same_filesystem_path, TaskWorktree,
    WorktreeError,
};
use crate::internal_docs::{inspect_child, names, open_directory, open_root};
use std::collections::hash_map::{Entry, HashMap};
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

const OPERATOR_LOCK_REFUSAL: &str = "worktree_operator_locked:";

/// A lock refusal is logged at the checkout, so reclaim callers only need to record the failure.
#[doc(hidden)]
pub fn is_operator_lock_refusal(error: &str) -> bool {
    error.starts_with(OPERATOR_LOCK_REFUSAL)
}

pub(super) fn repair_pending_checkout(
    worktree: &TaskWorktree,
) -> Result<CheckoutOperation, WorktreeError> {
    let operation = CheckoutOperation::claim(&worktree.path).map_err(WorktreeError::Git)?;
    if operation
        .is_initializing(&worktree.repo_root)
        .map_err(WorktreeError::InvalidExistingPath)?
    {
        let sha = worktree.checkout_sha();
        if branch_head_sha(&worktree.repo_root, &worktree.branch).as_deref() != Some(sha) {
            return Err(WorktreeError::InvalidExistingPath(format!(
                "initializing worktree {} has an unexpected branch tip; expected {sha}",
                worktree.path
            )));
        }
        // The task has not launched. Finish Git's interrupted checkout without moving its branch.
        let _git = crate::git_policy::worker::task_scope(worktree, &worktree.branch)
            .map_err(WorktreeError::Git)?;
        git(
            &worktree.path,
            &["reset", "--hard", "--no-recurse-submodules", sha],
        )
        .map_err(|error| {
            WorktreeError::Git(format!(
                "finish initializing worktree {}: {error}",
                worktree.path
            ))
        })?;
        operation
            .unlock_initializing(&worktree.repo_root, &worktree.path)
            .map_err(WorktreeError::Git)?;
    }
    Ok(operation)
}

/// The checkouts in use, with how many read them. Zero stands for the one operation
/// that creates, repairs or removes the checkout.
fn operations() -> &'static Mutex<HashMap<PathBuf, usize>> {
    static PATHS: OnceLock<Mutex<HashMap<PathBuf, usize>>> = OnceLock::new();
    PATHS.get_or_init(Mutex::default)
}

fn operation_key(path: &Path) -> PathBuf {
    // Resolve the parent, not the checkout, so the key stays the same as Git creates it.
    path.parent()
        .zip(path.file_name())
        .and_then(|(parent, leaf)| Some(parent.canonicalize().ok()?.join(leaf)))
        .unwrap_or_else(|| path.to_path_buf())
}

/// Share a guard with `git worktree add` so repair cannot mistake an active add for a dead one.
pub(crate) struct CheckoutOperation(PathBuf);

impl CheckoutOperation {
    pub(super) fn claim(path: &str) -> Result<Self, String> {
        Self::claim_path(&prefrontal_core::stored_path::resolve_stored_path(path))
    }

    pub(crate) fn claim_path(path: &Path) -> Result<Self, String> {
        let key = operation_key(path);
        let mut operations = operations()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match operations.entry(key.clone()) {
            Entry::Occupied(_) => Err(format!(
                "worktree operation in progress for {}",
                key.display()
            )),
            Entry::Vacant(entry) => {
                entry.insert(0);
                Ok(Self(key))
            }
        }
    }

    pub(super) fn is_initializing(&self, repo: &str) -> Result<bool, String> {
        let read = || -> io::Result<_> {
            let Some(admin) = registration_admin(repo, &self.0)? else {
                return Ok(None);
            };
            let file = match inspect_child(&admin, "locked".as_ref()) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error),
            };
            if !file.metadata()?.is_file() {
                return Err(io::Error::other("locked is not a regular file"));
            }
            let mut reason = Vec::new();
            file.take(4096).read_to_end(&mut reason)?;
            Ok(Some(reason))
        };
        match read()
            .map_err(|error| format!("inspect worktree lock for {}: {error}", self.0.display()))?
        {
            None => Ok(false),
            // Git writes its in-flight marker with write_file(), which appends one
            // trailing newline, so the file holds `initializing\n`. Accept the marker
            // with or without that single newline; anything else is an operator lock.
            Some(reason) if reason == b"initializing" || reason == b"initializing\n" => Ok(true),
            Some(reason) => Err(operator_lock(&self.0, &reason)),
        }
    }

    pub(super) fn unlock_initializing(&self, repo: &str, path: &str) -> Result<(), String> {
        // Check again after checkout repair or removal preparation, which can take a while.
        if self.is_initializing(repo)? {
            git(
                repo,
                &[
                    "worktree",
                    "unlock",
                    &prefrontal_process::git_path_str(path),
                ],
            )?;
        }
        Ok(())
    }
}

impl Drop for CheckoutOperation {
    fn drop(&mut self) {
        operations()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.0);
    }
}

/// Keeps a finished worker's checkout from being removed while its files are read.
/// Several can hold the same checkout.
pub struct CheckoutHold(PathBuf);

/// `None` while the checkout is being created or removed.
pub fn hold_checkout(path: &str) -> Option<CheckoutHold> {
    let key = operation_key(&prefrontal_core::stored_path::resolve_stored_path(path));
    let mut operations = operations()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let readers = operations.entry(key.clone());
    if matches!(&readers, Entry::Occupied(readers) if *readers.get() == 0) {
        return None;
    }
    *readers.or_insert(0) += 1;
    Some(CheckoutHold(key))
}

impl Drop for CheckoutHold {
    fn drop(&mut self) {
        let mut operations = operations()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Entry::Occupied(mut readers) = operations.entry(self.0.clone()) {
            *readers.get_mut() -= 1;
            if *readers.get() == 0 {
                readers.remove();
            }
        }
    }
}

fn registration_admin(repo: &str, path: &Path) -> io::Result<Option<File>> {
    if let Some((_, admin)) = linked_registration::registration(repo.as_ref(), path) {
        return Ok(Some(admin));
    }
    // An absent checkout has no .git pointer. Match its registration by the admin back-pointer.
    let Some(worktrees) =
        git_discovery::local_common_dir(repo).map(|common| common.join("worktrees"))
    else {
        return Ok(None);
    };
    let dir = match open_root(&worktrees) {
        Ok(dir) => dir,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut matched = None;
    for name in names(&dir)? {
        let Ok(admin) = open_directory(&dir, &name) else {
            continue;
        };
        let Some(back) = linked_registration::read_record(&admin, "gitdir") else {
            continue;
        };
        let pointer = worktrees
            .join(name)
            .join(back.trim_end_matches(['\r', '\n']));
        if pointer.file_name().is_some_and(|leaf| leaf == ".git")
            && pointer
                .parent()
                .is_some_and(|checkout| same_filesystem_path(checkout, path))
            && matched.replace(admin).is_some()
        {
            return Err(io::Error::other("ambiguous Git worktree registration"));
        }
    }
    Ok(matched)
}

/// The log line of a checkout lock. A person or a model wrote the lock's reason, so the
/// line gives only its size; the refusal itself quotes it.
fn operator_lock_log(path: &Path, reason: &str) -> String {
    format!(
        "{OPERATOR_LOCK_REFUSAL} {} is locked reason_bytes={}",
        path.display(),
        reason.len()
    )
}

fn operator_lock(path: &Path, reason: &[u8]) -> String {
    static LOGGED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let reason = String::from_utf8_lossy(reason);
    let message = format!(
        "{OPERATOR_LOCK_REFUSAL} {} is locked (reason: {reason:?})",
        path.display()
    );
    if prefrontal_core::held_memory::once("worktree.checkout_lock_log", &LOGGED)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(message.clone())
    {
        eprintln!("[prefrontal] WARN: {}", operator_lock_log(path, &reason));
    }
    message
}

#[cfg(test)]
mod log_content_tests {
    use super::*;

    #[test]
    fn the_log_line_of_a_lock_gives_the_size_of_its_reason() {
        let line = operator_lock_log(Path::new("/work/tree"), "marker words");
        assert!(is_operator_lock_refusal(&line), "{line}");
        assert!(
            line.contains("/work/tree is locked reason_bytes=12"),
            "{line}"
        );
        assert!(!line.contains("marker"), "{line}");
    }
}
