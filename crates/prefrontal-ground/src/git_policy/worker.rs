//! Git access to an operator-recorded worker checkout. Never resolve its `.git` file.

use std::{
    cell::RefCell,
    collections::BTreeSet,
    ffi::OsStr,
    fs,
    io::{self, Read},
    path::{Component, Path, PathBuf},
};

use prefrontal_process::Command;

mod discovery;
mod seal;
pub(crate) use discovery::{lookup, require};
#[cfg(all(test, windows))]
pub(crate) use seal::with_isolated_seals;
pub use seal::{prune_orphan_seals, CheckoutSealCleanup};

const CONFIG_LIMIT: u64 = 64 * 1024;

thread_local! {
    static CURRENT: RefCell<Option<WorkerGit>> = const { RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    pub(crate) static CONFIG_PARSER_CHILDREN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Carry the recorded Git directories and base commit through synchronous helpers that take only a path.
/// The scope ends before the blocking thread can service another task.
pub fn with_worker<T>(worker: Option<WorkerGit>, run: impl FnOnce() -> T) -> T {
    let _restore = scope(worker);
    run()
}

pub struct WorkerScope(Option<WorkerGit>, std::marker::PhantomData<std::rc::Rc<()>>);

impl WorkerScope {
    pub fn refusal(&self) -> Option<String> {
        CURRENT.with(|slot| slot.borrow().as_ref()?.last_refusal.lock().ok()?.clone())
    }
}

impl Drop for WorkerScope {
    fn drop(&mut self) {
        CURRENT.with(|slot| slot.replace(self.0.take()));
    }
}

pub(crate) fn scope(worker: Option<WorkerGit>) -> WorkerScope {
    WorkerScope(
        CURRENT.with(|slot| slot.replace(worker)),
        std::marker::PhantomData,
    )
}

pub fn task_scope(
    worktree: &crate::worktree::TaskWorktree,
    task: &str,
) -> Result<WorkerScope, String> {
    let path = Path::new(&worktree.path);
    if let Some(worker) = current(path) {
        if worker.recorded_checkout == path {
            return Ok(scope(Some(worker)));
        }
    }
    if crate::test_mode::active()
        && (path == Path::new(&worktree.repo_root) || !path.join(".git").exists())
    {
        return Ok(scope(None));
    }
    let worker = WorkerGit::from_task(worktree, task)?;
    Ok(scope(Some(worker)))
}

pub(crate) fn pool_binding(
    repo: &str,
    path: &str,
    base: &str,
) -> Result<(String, WorkerScope), crate::worktree::WorktreeError> {
    use crate::worktree::WorktreeError;
    let worker = WorkerGit::registered(Path::new(repo), Path::new(path), None, Some(base), path)
        .map_err(WorktreeError::Git)?;
    Ok((
        worker.id().map_err(WorktreeError::Git)?.to_owned(),
        scope(Some(worker)),
    ))
}

pub(crate) fn task_scope_if_present(
    worktree: &crate::worktree::TaskWorktree,
    task: &str,
) -> Result<Option<WorkerScope>, String> {
    Path::new(&worktree.path)
        .is_dir()
        .then(|| task_scope(worktree, task))
        .transpose()
}

pub(crate) fn current(root: &Path) -> Option<WorkerGit> {
    CURRENT.with(|slot| {
        slot.borrow()
            .as_ref()
            .filter(|worker| {
                root.starts_with(&worker.recorded_checkout)
                    || root.starts_with(&worker.checkout)
                    || root
                        .canonicalize()
                        .is_ok_and(|path| path.starts_with(&worker.checkout))
            })
            .cloned()
    })
}

impl crate::worktree::TaskWorktree {
    /// Locate the worker's index lock through its registered Git metadata, not its `.git` file.
    pub fn recorded_index_lock(&self, task: &str) -> Option<PathBuf> {
        let _scope = task_scope_if_present(self, task).ok()??;
        let worker = current(Path::new(&self.path))?;
        Some(worker.admin().join("index.lock"))
    }

    pub fn seal_new_git_metadata(&self) -> Result<(), crate::worktree::WorktreeError> {
        let worker = WorkerGit::from_task(self, &self.branch)
            .map_err(crate::worktree::WorktreeError::Git)?;
        crate::worktree::seal_git_metadata(&worker).map_err(crate::worktree::WorktreeError::Git)
    }

    #[doc(hidden)]
    pub fn recorded_dirty_status(&self, task: &str) -> Option<String> {
        let _git = task_scope(self, task).ok()?;
        crate::worktree::read_worktree_dirty_status(&self.path)
    }

    pub fn recorded_dirty_status_until(
        &self,
        task: &str,
        deadline: std::time::Instant,
    ) -> Option<String> {
        let _git = task_scope(self, task).ok()?;
        crate::worktree::read_worktree_dirty_status_until(&self.path, deadline)
    }

    #[doc(hidden)]
    pub fn bind_git_and_protect(&mut self) -> Result<(), crate::worktree::WorktreeError> {
        use crate::worktree::WorktreeError;

        // Launch tests can use placeholders or the primary fixture checkout.
        if crate::test_mode::active()
            && (!Path::new(&self.path).join(".git").exists() || self.path == self.repo_root)
        {
            return Ok(());
        }
        let worker = WorkerGit::from_task(self, &self.branch).map_err(WorktreeError::Git)?;
        worker.validate().map_err(WorktreeError::Git)?;
        if self.git_admin_id.is_none() {
            self.git_admin_id = Some(worker.id().map_err(WorktreeError::Git)?.to_owned());
        }
        crate::worktree::ensure_registered_push_protection(
            &self.repo_root,
            &self.path,
            self.git_admin_id.as_deref(),
        )
    }
}

#[doc(hidden)]
pub fn pool_git_scope(
    repo: &str,
    path: &str,
    base: &str,
) -> Result<impl Drop, crate::worktree::WorktreeError> {
    pool_binding(repo, path, base).map(|(_, scope)| scope)
}

#[derive(Clone, Debug)]
pub struct WorkerGit {
    recorded_checkout: PathBuf,
    checkout: PathBuf,
    common: PathBuf,
    admin: PathBuf,
    source: Option<PathBuf>,
    base: Option<String>,
    task: String,
    last_refusal: std::sync::Arc<std::sync::Mutex<Option<String>>>,
}

impl WorkerGit {
    pub fn from_task(worktree: &crate::worktree::TaskWorktree, task: &str) -> Result<Self, String> {
        if let Some(binding) = worktree.recorded_execution_binding() {
            return Self::in_common(
                &prefrontal_core::stored_path::resolve_stored_path(&binding.common_dir),
                Path::new(&worktree.path),
                worktree.git_admin_id.as_deref(),
                Some(&worktree.base_sha),
                task,
            )?
            .with_source(&prefrontal_core::stored_path::resolve_stored_path(
                &binding.root,
            ));
        }
        Self::registered(
            Path::new(&worktree.repo_root),
            Path::new(&worktree.path),
            worktree.git_admin_id.as_deref(),
            Some(&worktree.base_sha),
            task,
        )
    }

    pub(crate) fn registered(
        repo: &Path,
        checkout: &Path,
        admin_id: Option<&str>,
        base: Option<&str>,
        task: &str,
    ) -> Result<Self, String> {
        if let Some(worker) = lookup(repo)? {
            worker.validate()?;
            return Self::in_common(worker.common(), checkout, admin_id, base, task)?
                .with_source(repo);
        }
        let direct = repo.join(".git");
        if direct.is_dir() {
            return Self::in_common(&direct, checkout, admin_id, base, task)?.with_source(repo);
        }
        let mut command = super::internal_command(repo, OsStr::new("git"));
        command.args(["rev-parse", "--path-format=absolute", "--git-common-dir"]);
        let output = crate::worktree::run_core_git_command(command)?;
        if !output.status.success() {
            return Err("could not read the registered repository's Git directory".into());
        }
        let common = Path::new(
            std::str::from_utf8(&output.stdout)
                .map_err(|e| e.to_string())?
                .trim_end_matches(['\r', '\n']),
        );
        Self::in_common(common, checkout, admin_id, base, task)?.with_source(repo)
    }

    pub(crate) fn in_common(
        common: &Path,
        checkout: &Path,
        admin_id: Option<&str>,
        base: Option<&str>,
        task: &str,
    ) -> Result<Self, String> {
        let common = common.canonicalize().map_err(|e| e.to_string())?;
        let recorded_checkout = checkout.to_path_buf();
        let checkout = checkout.canonicalize().map_err(|e| e.to_string())?;
        let worktrees = common.join("worktrees");
        let admin = if let Some(id) = admin_id {
            let mut parts = Path::new(id).components();
            if !matches!(parts.next(), Some(Component::Normal(part)) if part == id)
                || parts.next().is_some()
            {
                return Err("invalid recorded Git worktree ID".into());
            }
            worktrees.join(id)
        } else {
            find_registration(&worktrees, &checkout).map_err(|reason| refusal(task, &reason))?
        };
        if !fs::symlink_metadata(&admin).is_ok_and(|metadata| metadata.is_dir())
            || !fs::symlink_metadata(&worktrees).is_ok_and(|metadata| metadata.is_dir())
        {
            return Err(refusal(task, "invalid Git worktree registration"));
        }
        Ok(Self {
            recorded_checkout,
            checkout,
            common,
            admin,
            source: None,
            base: base.map(str::to_owned),
            task: task.to_owned(),
            last_refusal: Default::default(),
        })
    }

    pub(crate) fn id(&self) -> Result<&str, String> {
        self.admin
            .file_name()
            .and_then(OsStr::to_str)
            .ok_or_else(|| "Git worktree ID is not UTF-8".into())
    }

    pub fn publish_seal(&self) -> Result<(), String> {
        self.seal_new_checkout()
            .map_err(|reason| refusal(&self.task, &reason))
    }

    pub(crate) fn config_written_by_core(&self) -> Result<(), String> {
        self.renew_config_seal()
            .map_err(|reason| refusal(&self.task, &reason))
    }

    pub(crate) fn admin(&self) -> &Path {
        &self.admin
    }

    #[cfg(all(test, unix))]
    pub(crate) fn seal_path_for_test(&self) -> PathBuf {
        seal::seal_path(&self.checkout)
    }

    pub(crate) fn common(&self) -> &Path {
        &self.common
    }

    pub(crate) fn checkout(&self) -> &Path {
        &self.checkout
    }

    pub(crate) fn source(&self) -> Option<&Path> {
        self.source.as_deref()
    }

    pub(crate) fn with_source(mut self, path: &Path) -> Result<Self, String> {
        self.source = Some(path.canonicalize().map_err(|error| error.to_string())?);
        Ok(self)
    }

    pub(crate) fn command(
        &self,
        executable: &OsStr,
        subcommand: &OsStr,
    ) -> Result<Command, String> {
        self.validate()?;
        self.command_in(&self.checkout, executable, subcommand)
    }

    /// A command that reads `work_tree` as this checkout's files. Core moves a checkout aside
    /// before deleting it, and the seal names only the place it was moved from. The caller must
    /// call [`Self::validate`] before the move; Git gets every directory as an argument, so the
    /// checkout's own `.git` file is never read.
    pub(crate) fn command_in(
        &self,
        work_tree: &Path,
        executable: &OsStr,
        subcommand: &OsStr,
    ) -> Result<Command, String> {
        let mut command = super::internal_command_with_pathspecs(
            work_tree,
            executable,
            subcommand != "check-ignore",
        );
        super::disallow_worker_programs(&mut command);
        command
            .arg("-c")
            .arg(prefixed(
                "core.hooksPath=",
                prefrontal_process::git_path(&seal::empty_hooks()?).as_ref(),
            ))
            .args(["-c", "core.attributesFile=/dev/null"])
            .arg(prefixed(
                "--git-dir=",
                prefrontal_process::git_path(&self.admin).as_ref(),
            ))
            .arg(prefixed(
                "--work-tree=",
                prefrontal_process::git_path(work_tree).as_ref(),
            ))
            .arg("--no-replace-objects")
            .env("GIT_ATTR_NOSYSTEM", "1")
            .env(
                "GIT_COMMON_DIR",
                prefrontal_process::git_path(&self.common).as_ref(),
            );
        if ["status", "add", "commit"]
            .iter()
            .any(|op| subcommand == *op)
        {
            let base = self.base.as_deref().filter(|base| {
                matches!(base.len(), 40 | 64) && base.bytes().all(|b| b.is_ascii_hexdigit())
            });
            let base = base.ok_or("worker Git needs a recorded base commit for attributes")?;
            // An older Git refuses the option and reads the checkout's own
            // attributes. With those a worker can change line endings and choose
            // among the filters of the person's own configuration, but it can't
            // name a program: the checkout's configuration is sealed.
            if prefrontal_process::git_at_least(2, 41) {
                command.arg(format!("--attr-source={base}"));
            }
        }
        Ok(command)
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        self.verify_seal().map_err(|reason| {
            let message = refusal(&self.task, &reason);
            if let Ok(mut slot) = self.last_refusal.lock() {
                *slot = Some(message.clone());
            }
            message
        })
    }

    pub(crate) fn command_at(
        &self,
        root: &Path,
        executable: &OsStr,
        subcommand: &OsStr,
    ) -> Result<Command, String> {
        let cwd = root.canonicalize().map_err(|error| error.to_string())?;
        if !cwd.starts_with(&self.checkout) || !cwd.is_dir() {
            return Err(refusal(
                &self.task,
                "command directory is outside the recorded checkout",
            ));
        }
        // Git still needs the caller's prefix for relative file operands and
        // output. The explicit admin and work-tree arguments select the checkout.
        let mut command = self.command(executable, subcommand)?;
        command.current_dir(cwd);
        Ok(command)
    }

    pub(crate) fn evidence_command(
        &self,
        root: &Path,
        executable: &OsStr,
        args: &[&str],
    ) -> Result<Command, String> {
        let op = super::validate_args(args)?;
        let mut command = self.command_at(root, executable, OsStr::new(op))?;
        super::append_evidence_args(&mut command, op, args);
        Ok(command)
    }

    pub(crate) fn output(&self, args: &[&str]) -> Result<std::process::Output, String> {
        let op = args.first().ok_or("missing internal Git subcommand")?;
        let mut command = self.command(OsStr::new("git"), OsStr::new(op))?;
        super::add_internal_args(&mut command, args.iter().map(OsStr::new));
        crate::worktree::run_core_git_command(command)
    }

    pub(crate) fn text(&self, args: &[&str]) -> Result<String, String> {
        let output = self.output(args)?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(format!("Git exited {}: {}", output.status, stderr.trim()));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    fn check_config_bytes(&self, input: Option<&[u8]>) -> Result<(), String> {
        let Some(input) = input else {
            return Ok(());
        };
        // Use Git's own syntax and case-folding rules without following includes
        // or allowing the worker's config to take effect in the parser process.
        let mut command = super::internal_command(&self.common, OsStr::new("git"));
        command.args([
            "config",
            "--no-includes",
            "--file",
            "-",
            "--null",
            "--name-only",
            "--list",
        ]);
        #[cfg(test)]
        CONFIG_PARSER_CHILDREN.set(CONFIG_PARSER_CHILDREN.get() + 1);
        let output = crate::bounded_process::run_bounded_output(
            command,
            Some(input),
            std::time::Instant::now() + std::time::Duration::from_secs(2),
            CONFIG_LIMIT as usize,
            CONFIG_LIMIT as usize,
        )?;
        if !output.status.is_some_and(|status| status.success()) {
            return Err("invalid or unreadable Git worktree configuration".into());
        }
        let keys = std::str::from_utf8(&output.stdout).map_err(|e| e.to_string())?;
        let unexpected: BTreeSet<_> = keys
            .trim_end_matches('\0')
            .split('\0')
            .filter(|key| !key.is_empty() && !crate::worktree::push_protection_key(key))
            .collect();
        if unexpected.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "unexpected keys in config.worktree: {unexpected:?}"
            ))
        }
    }
}

fn find_registration(worktrees: &Path, checkout: &Path) -> Result<PathBuf, String> {
    let expected = checkout.join(".git");
    let mut found = None;
    for entry in fs::read_dir(worktrees).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        if !entry.file_type().map_err(|e| e.to_string())?.is_dir() {
            continue;
        }
        let admin = entry.path();
        let Some(link) = read_regular(&admin.join("gitdir")).map_err(|e| e.to_string())? else {
            continue;
        };
        let Ok(link) = std::str::from_utf8(&link) else {
            continue;
        };
        let link = admin.join(link.trim_end_matches(['\r', '\n']));
        // Resolve the parent but never follow or read the checkout's `.git` file.
        if link.file_name() == expected.file_name()
            && link
                .parent()
                .and_then(|path| path.canonicalize().ok())
                .as_deref()
                == Some(checkout)
            && found.replace(admin).is_some()
        {
            return Err("ambiguous Git worktree registration".into());
        }
    }
    found.ok_or_else(|| "missing Git worktree registration".into())
}

#[cfg(test)]
thread_local! {
    static GITDIR_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn read_regular(path: &Path) -> io::Result<Option<Vec<u8>>> {
    #[cfg(test)]
    if path.file_name() == Some(OsStr::new("gitdir")) {
        GITDIR_READS.set(GITDIR_READS.get() + 1);
    }
    #[cfg(unix)]
    let opened = {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
    };
    #[cfg(windows)]
    let opened = (|| {
        let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        let directory = crate::internal_docs::open_root(parent)?;
        crate::internal_docs::open_relative_file(&directory, Path::new(name))
    })();
    let file = match opened {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("expected a regular file"));
    }
    let mut contents = Vec::new();
    file.take(CONFIG_LIMIT + 1).read_to_end(&mut contents)?;
    if contents.len() as u64 > CONFIG_LIMIT {
        return Err(io::Error::other("Git administrative file is too large"));
    }
    Ok(Some(contents))
}

fn prefixed(prefix: &str, path: &Path) -> std::ffi::OsString {
    let mut arg = std::ffi::OsString::from(prefix);
    arg.push(path);
    arg
}

fn refusal(task: &str, reason: &str) -> String {
    eprintln!(
        "[prefrontal] refused to run Git in the checkout of worker task {task:?}: {}",
        reason.escape_debug()
    );
    format!("prefrontal refused to run Git in this worker checkout: {reason}")
}

#[cfg(test)]
mod tests;
