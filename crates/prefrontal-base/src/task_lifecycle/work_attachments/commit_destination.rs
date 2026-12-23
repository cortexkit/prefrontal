use super::{ensure_sidekick_answers_ignore, not_ignored, refusal, unsafe_target, Attachment};
use crate::op_error::ManagerOpError;
use crate::worktree::{core_git_command, run_core_git_command, TaskWorktree};
use prefrontal_process::{git_path, git_path_str, git_relative_key};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[cfg(test)]
mod tests;

pub(super) fn validate(
    worktree: &TaskWorktree,
    attachments: &[Attachment],
) -> Result<(), ManagerOpError> {
    if attachments.is_empty() {
        return Ok(());
    }
    #[cfg(any(test, feature = "test-support"))]
    test_hook::call(Path::new(&worktree.repo_root));
    crate::call_keepalive::blocking::check().map_err(ManagerOpError::store)?;

    let repo = &worktree.repo_root;
    let mut command = core_git_command(repo);
    command.args(["rev-parse", "--path-format=absolute", "--git-common-dir"]);
    let common = run_core_git_command(command).map_err(ManagerOpError::store)?;
    if !common.status.success() {
        return Err(inspect_error());
    }
    let common = std::str::from_utf8(&common.stdout).map_err(ManagerOpError::store)?;
    let common = git_path_str(common.trim_end_matches(['\n', '\r']));
    if !Path::new(common.as_ref()).is_absolute() {
        return Err(inspect_error());
    }

    let mut builder = tempfile::Builder::new();
    builder.prefix("prefrontal-attach-");
    #[cfg(any(test, feature = "test-support"))]
    let scratch = builder.tempdir_in(prefrontal_test_support::scratch_root());
    #[cfg(not(any(test, feature = "test-support")))]
    let scratch = builder.tempdir_in(std::env::temp_dir());
    let scratch = scratch.map_err(ManagerOpError::store)?;
    let mut tree = CommitTree {
        repo,
        commit: worktree.checkout_sha(),
        entries: BTreeMap::new(),
    };
    let mut staged = BTreeSet::new();
    for attachment in attachments {
        crate::call_keepalive::blocking::check().map_err(ManagerOpError::store)?;
        let path = &attachment.relative;
        if tree.entry(path)?.is_some() {
            return Err(refusal("attach_tracked_path", path.display()));
        }
        if path
            .components()
            .any(|component| component.as_os_str().eq_ignore_ascii_case(".git"))
        {
            return Err(unsafe_target(path));
        }
        for parent in path.ancestors().skip(1) {
            if tree
                .entry(parent)?
                .is_some_and(|entry| entry.mode == "120000")
            {
                return Err(unsafe_target(path));
            }
            if staged.insert(parent) {
                tree.stage_ignore(parent, scratch.path())?;
            }
        }
        ensure_sidekick_answers_ignore(scratch.path(), std::slice::from_ref(attachment))?;

        // Use the common repository for info/exclude and configuration, but read
        // per-directory rules only from the commit, never from the source checkout.
        let mut command = core_git_command(scratch.path());
        command
            .env("GIT_DIR", common.as_ref())
            .env("GIT_WORK_TREE", git_path(scratch.path()).as_os_str())
            .args(["check-ignore", "--no-index", "--quiet", "--"]);
        // A leading "./" keeps a colon in the filename from becoming pathspec magic.
        let operand = Path::new(".").join(path);
        if let Some(operand) = operand.to_str() {
            command.arg(git_relative_key(operand).as_ref());
        } else {
            command.arg(operand);
        }
        if !run_core_git_command(command)
            .map_err(ManagerOpError::store)?
            .status
            .success()
        {
            return Err(not_ignored(path));
        }
    }
    Ok(())
}

struct Entry {
    mode: String,
    oid: String,
}

struct CommitTree<'a> {
    repo: &'a str,
    commit: &'a str,
    entries: BTreeMap<PathBuf, Option<Entry>>,
}

impl CommitTree<'_> {
    fn entry(&mut self, path: &Path) -> Result<Option<&Entry>, ManagerOpError> {
        if !self.entries.contains_key(path) {
            let entry = self.read_entry(path)?;
            self.entries.insert(path.to_path_buf(), entry);
        }
        Ok(self.entries[path].as_ref())
    }

    fn read_entry(&mut self, path: &Path) -> Result<Option<Entry>, ManagerOpError> {
        let Some((parent, name)) = path.parent().zip(path.file_name()) else {
            return Ok(None);
        };
        let repo = self.repo;
        let tree = if parent.as_os_str().is_empty() {
            self.commit
        } else {
            match self.entry(parent)? {
                Some(entry) if entry.mode == "040000" => &entry.oid,
                _ => return Ok(None),
            }
        };
        // Query a single component relative to its parent tree. Passing a whole
        // directory as a recursive pathspec could enumerate unrelated files.
        let mut command = core_git_command(repo);
        command
            .args(["--literal-pathspecs", "ls-tree", "-z", tree, "--"])
            .arg(name);
        let output = run_core_git_command(command).map_err(ManagerOpError::store)?;
        if !output.status.success() {
            return Err(inspect_error());
        }
        if output.stdout.is_empty() {
            return Ok(None);
        }
        let header = output
            .stdout
            .split(|byte| *byte == b'\t')
            .next()
            .unwrap_or_default();
        let header = std::str::from_utf8(header).map_err(ManagerOpError::store)?;
        let mut fields = header.split_whitespace();
        let (Some(mode), Some(oid)) = (fields.next(), fields.nth(1)) else {
            return Err(inspect_error());
        };
        Ok(Some(Entry {
            mode: mode.to_owned(),
            oid: oid.to_owned(),
        }))
    }

    fn stage_ignore(&mut self, parent: &Path, scratch: &Path) -> Result<(), ManagerOpError> {
        let repo = self.repo;
        let relative = parent.join(".gitignore");
        let Some(entry) = self.entry(&relative)? else {
            return Ok(());
        };
        // Git does not follow a symlink when reading a worktree's .gitignore.
        if !matches!(entry.mode.as_str(), "100644" | "100755") {
            return Ok(());
        }
        let mut command = core_git_command(repo);
        command.args(["cat-file", "blob", &entry.oid]);
        let output = run_core_git_command(command).map_err(ManagerOpError::store)?;
        if !output.status.success() {
            return Err(inspect_error());
        }
        std::fs::create_dir_all(scratch.join(parent)).map_err(ManagerOpError::store)?;
        std::fs::write(scratch.join(relative), output.stdout).map_err(ManagerOpError::store)
    }
}

fn inspect_error() -> ManagerOpError {
    ManagerOpError::store("cannot inspect tracked attachment path")
}

#[cfg(any(test, feature = "test-support"))]
pub(in super::super) mod test_hook {
    use super::*;
    use std::sync::{Arc, LazyLock, Mutex};

    type Observer = Arc<dyn Fn() + Send + Sync>;
    static OBSERVERS: LazyLock<Mutex<BTreeMap<PathBuf, Observer>>> =
        LazyLock::new(Default::default);

    pub fn observe_commit_check_for_tests(
        repo: &Path,
        observe: impl Fn() + Send + Sync + 'static,
    ) -> impl Drop {
        struct Guard(PathBuf);
        impl Drop for Guard {
            fn drop(&mut self) {
                OBSERVERS.lock().unwrap().remove(&self.0);
            }
        }

        let repo = repo.canonicalize().unwrap();
        let prior = OBSERVERS
            .lock()
            .unwrap()
            .insert(repo.clone(), Arc::new(observe));
        assert!(
            prior.is_none(),
            "attachment checks already observed for {repo:?}"
        );
        Guard(repo)
    }

    pub(super) fn call(repo: &Path) {
        let Ok(repo) = repo.canonicalize() else {
            return;
        };
        let observe = OBSERVERS.lock().unwrap().get(&repo).cloned();
        if let Some(observe) = observe {
            observe();
        }
    }
}
