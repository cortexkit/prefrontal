use super::virtual_merge::{virtual_merge, GitStep, VirtualMerge, WHOLE_INDEX};
use super::{
    git_failure, run_core_git, Refusal, WorktreeError, CORE_GIT_STDOUT_CAP, CORE_GIT_TIMEOUT,
};
use crate::git_policy::work_list_git;
use prefrontal_process::{git_path_str, Command};
use std::collections::BTreeSet;
use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::process::Output;
use std::sync::{Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant};

// Git for Windows rejects a GIT_DIR longer than PATH_MAX - 40 bytes (260 - 40),
// before its core.longpaths handling can help.
const WINDOWS_GIT_DIR_LIMIT: usize = 260 - 40;

#[cfg(test)]
mod tests;

pub(super) fn wait_for_worktree_administration(
    lock: Option<&Mutex<()>>,
) -> Result<Option<MutexGuard<'_, ()>>, String> {
    use crate::call_keepalive::blocking;

    let Some(lock) = lock else { return Ok(None) };
    if !blocking::active() {
        return Ok(Some(
            lock.lock().unwrap_or_else(|poison| poison.into_inner()),
        ));
    }
    // Another Git command can hold this lock for a whole checkout. Keep sending
    // pulses and observing cancellation before the waiting command starts Git.
    loop {
        blocking::check().map_err(|error| error.to_string())?;
        match lock.try_lock() {
            Ok(held) => return Ok(Some(held)),
            Err(TryLockError::Poisoned(poison)) => return Ok(Some(poison.into_inner())),
            Err(TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(50)),
        }
    }
}

/// Start a Git command for core's own work in `cwd`, under core's repository-hook policy:
/// core's Git never runs repository hooks or a filesystem monitor, and disables terminal
/// credential prompts. Configured hooks and monitors may run programs that can block, prompt,
/// or change state while core holds settlement and reclaim locks; core cannot answer a
/// terminal prompt because it has no terminal. A worker's own Git in its worktree still runs
/// the repository's hooks, through the forwarding hooks push protection installs.
pub fn core_git_command(cwd: impl AsRef<Path>) -> Command {
    let mut command = crate::git_policy::core_command(cwd.as_ref(), OsStr::new("git"));
    // Git's inherited checkout overrides take precedence over the command directory.
    // Core reads and writes must use the repository selected by the caller of this helper.
    command
        .env_remove("GIT_DIR")
        .env_remove("GIT_COMMON_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE");
    command
}

/// True when at least one path is ignored by Git in the worktree, using one child for the batch.
pub fn any_git_ignored<'a>(
    worktree_path: &str,
    rel_paths: impl Iterator<Item = &'a String>,
) -> Result<bool, String> {
    let input = git_ignore_input(rel_paths)?;
    if input.is_empty() {
        return Ok(false);
    }
    Ok(git_check_ignore(worktree_path, ["-z", "--stdin"], Some(&input))?.is_some())
}

/// True when every path is ignored by Git in the worktree, using one child for the batch.
pub fn all_git_ignored(worktree_path: &str, rel_paths: &[String]) -> Result<bool, String> {
    let input = git_ignore_input(rel_paths.iter())?;
    if input.is_empty() {
        return Ok(true);
    }
    // Git echoes ignored records in input order. Exit 0 alone only means some matched.
    let ignored = git_check_ignore(worktree_path, ["-z", "--stdin"], Some(&input))?;
    Ok(ignored.as_deref() == Some(input.as_slice()))
}

/// Return the relative paths that Git ignores, excluding files tracked in this checkout.
pub fn git_ignored_paths<'a>(
    worktree_path: &str,
    rel_paths: impl Iterator<Item = &'a String>,
) -> Result<BTreeSet<String>, String> {
    let input = git_ignore_input(rel_paths)?;
    if input.is_empty() {
        return Ok(BTreeSet::new());
    }
    let ignored = git_check_ignore(worktree_path, ["-z", "--stdin"], Some(&input))?;
    let text = std::str::from_utf8(ignored.as_deref().unwrap_or_default())
        .map_err(|error| format!("git check-ignore: {error}"))?;
    Ok(text
        .split('\0')
        .filter_map(|path| path.strip_prefix("./"))
        .map(str::to_owned)
        .collect())
}

fn git_ignore_input<'a>(rel_paths: impl Iterator<Item = &'a String>) -> Result<Vec<u8>, String> {
    let mut input = Vec::new();
    for path in rel_paths {
        if path.as_bytes().contains(&0) {
            return Err("git check-ignore: path contains a NUL byte".into());
        }
        // check-ignore does not support Git's literal-pathspecs option.
        if !Path::new(path).is_absolute() {
            input.extend_from_slice(b"./");
        }
        input.extend_from_slice(path.as_bytes());
        input.push(0);
    }
    Ok(input)
}

/// True when `rel_path` is ignored by Git in the worktree (`git check-ignore -q` exits 0).
pub fn is_git_ignored(worktree_path: &str, rel_path: &str) -> Result<bool, String> {
    let rel_path = Path::new(if Path::new(rel_path).is_absolute() {
        ""
    } else {
        "."
    })
    .join(rel_path);
    super::note_git_spawn();
    Ok(git_check_ignore(
        worktree_path,
        [OsStr::new("-q"), OsStr::new("--"), rel_path.as_os_str()],
        None,
    )?
    .is_some())
}

fn git_check_ignore(
    worktree_path: &str,
    args: impl IntoIterator<Item = impl AsRef<OsStr>>,
    input: Option<&[u8]>,
) -> Result<Option<Vec<u8>>, String> {
    let mut command = crate::git_policy::operation_command(
        Path::new(worktree_path),
        OsStr::new("git"),
        OsStr::new("check-ignore"),
    )?;
    command.arg("check-ignore").args(args);
    let output = run_core_git(command, input, Instant::now() + CORE_GIT_TIMEOUT)
        .map_err(|error| format!("git check-ignore: {error}"))?;
    match output.status.code() {
        Some(0) => Ok(Some(output.stdout)),
        Some(1) => Ok(None),
        _ => Err(format!("git check-ignore: {}", git_failure(&output))),
    }
}

pub(super) fn git_raw_until(
    cwd: &str,
    args: &[&str],
    deadline: Instant,
) -> Result<Output, Refusal> {
    let step = GitStep {
        args,
        ..Default::default()
    };
    raw_with_objects(cwd, &step, deadline, None)
}

pub(super) fn git_raw_with_input_until(
    cwd: &str,
    args: &[&str],
    input: &[u8],
    deadline: Instant,
) -> Result<Output, Refusal> {
    let step = GitStep {
        args,
        input: Some(input),
        ..Default::default()
    };
    raw_with_objects(cwd, &step, deadline, None)
}

fn raw_with_objects(
    cwd: &str,
    step: &GitStep<'_>,
    deadline: Instant,
    objects: Option<&MergeObjects>,
) -> Result<Output, Refusal> {
    let GitStep { args, index, input } = *step;
    let translated = prefrontal_core::stored_path::resolve_stored_path(cwd);
    let cwd = translated
        .to_str()
        .ok_or_else(|| Refusal::new("git_unavailable", "checkout path is not UTF-8"))?;
    super::note_git_spawn_at(cwd);
    super::note_git_command(cwd, args);

    let root = Path::new(cwd);
    let bounded = work_list_git::in_delivery_scope();
    if bounded && input.is_some() && objects.is_none() {
        return Err(Refusal::new(
            "git_unavailable",
            "batch Git input is not supported in a delivery scope",
        ));
    }
    let mut command = if bounded {
        crate::git_policy::operation_command(root, OsStr::new("git"), OsStr::new(args[0]))
    } else {
        match crate::git_policy::worker::lookup(root) {
            Ok(Some(worker)) => worker.command_at(root, OsStr::new("git"), OsStr::new(args[0])),
            Ok(None) => Ok(core_git_command(root)),
            Err(error) => Err(error),
        }
    }
    .map_err(|error| Refusal::new("git_unavailable", error))?;
    add_step(&mut command, step);
    if let Some(objects) = objects {
        objects.apply(&mut command);
    }
    // `merge-file` exits with the number of conflicts, so more than one is no
    // failure. The cap is higher here than for a listing, because `merge-file`
    // and `cat-file` answer with whole files.
    let counts_conflicts = args[0] == "merge-file";
    if bounded && (index.is_some() || input.is_some() || counts_conflicts) {
        work_list_git::output_with_input(command, input, CORE_GIT_STDOUT_CAP, |code| {
            code <= 1 || counts_conflicts && code < 128
        })
        .map_err(|error| Refusal::new("git_unavailable", error))
    } else if bounded {
        work_list_git::command_output(command)
            .map_err(|error| Refusal::new("git_unavailable", error))
    } else {
        run_core_git(command, input, deadline).map_err(|error| {
            Refusal::new(
                "git_unavailable",
                format!("could not run git in {cwd}: {error}"),
            )
        })
    }
}

/// Add the arguments of `step` to a command that its caller's policy started, and
/// the index it uses. Any policy that removes an inherited index has done so by now.
pub(super) fn add_step(command: &mut Command, step: &GitStep<'_>) {
    if let Some(index) = step.index {
        command.args(WHOLE_INDEX).env(
            "GIT_INDEX_FILE",
            prefrontal_process::git_path(index).as_os_str(),
        );
    }
    crate::git_policy::add_internal_args(command, step.args.iter().map(OsStr::new));
}

/// Merge `theirs` into `ours` without keeping the objects that takes.
pub(super) fn git_probe_merge(
    cwd: &str,
    ours: &str,
    theirs: &str,
) -> Result<VirtualMerge, Refusal> {
    MergeObjects::for_raw(cwd)?.virtual_merge(cwd, None, [ours, theirs])
}

/// [`git_probe_merge`] under core's own Git policy, also in a worker's checkout.
pub fn core_git_probe_merge(cwd: &str, ours: &str, theirs: &str) -> Result<VirtualMerge, String> {
    let deadline = Instant::now() + CORE_GIT_TIMEOUT;
    let objects = resolve_merge_objects(
        |args| {
            let mut command = core_git_command(cwd);
            command.args(args);
            run_core_git(command, None, deadline)
        },
        |error| error,
    )?;
    virtual_merge(
        &mut |step| {
            let mut command = core_git_command(cwd);
            add_step(&mut command, step);
            objects.apply(&mut command);
            run_core_git(command, step.input, deadline)
                .map_err(|error| Refusal::new("git_unavailable", error))
        },
        None,
        [ours, theirs],
    )
    .map_err(|refusal| refusal.message)
}

/// A folder of our own for the files of one merge, deleted with the value.
pub(super) fn merge_scratch(prefix: &str) -> std::io::Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    #[cfg(any(test, feature = "test-support"))]
    return builder.tempdir_in(prefrontal_test_support::scratch_root());
    #[cfg(not(any(test, feature = "test-support")))]
    builder.tempdir_in(std::env::temp_dir())
}

fn resolve_merge_objects<E>(
    run: impl FnOnce(&[&str]) -> Result<Output, E>,
    error: impl Fn(String) -> E,
) -> Result<MergeObjects, E> {
    // Let Git resolve the common object store, including when cwd is a linked checkout.
    let output = run(&[
        "rev-parse",
        "--path-format=absolute",
        "--git-path",
        "objects",
    ])?;
    if !output.status.success() {
        return Err(error(format!(
            "could not locate Git objects: {}",
            super::git_failure(&output)
        )));
    }
    let source = output.stdout.strip_suffix(b"\n").unwrap_or(&output.stdout);
    #[cfg(windows)]
    let source = source.strip_suffix(b"\r").unwrap_or(source);
    MergeObjects::new(source).map_err(error)
}

/// A private object store for virtual merges and any reads of the resulting tree.
pub(super) struct MergeObjects {
    scratch: tempfile::TempDir,
    alternate: OsString,
}

impl MergeObjects {
    pub(super) fn for_raw(cwd: &str) -> Result<Self, Refusal> {
        resolve_merge_objects(
            |args| git_raw_until(cwd, args, Instant::now() + CORE_GIT_TIMEOUT),
            |error| Refusal::new("git_unavailable", error),
        )
    }

    pub(super) fn git_raw(&self, cwd: &str, args: &[&str]) -> Result<Output, Refusal> {
        self.step(
            cwd,
            &GitStep {
                args,
                ..Default::default()
            },
        )
    }

    pub(super) fn step(&self, cwd: &str, step: &GitStep<'_>) -> Result<Output, Refusal> {
        // The supervised process exits before the caller can drop the scratch store.
        raw_with_objects(cwd, step, Instant::now() + CORE_GIT_TIMEOUT, Some(self))
    }

    pub(super) fn virtual_merge(
        &self,
        cwd: &str,
        base: Option<&str>,
        sides: [&str; 2],
    ) -> Result<VirtualMerge, Refusal> {
        virtual_merge(&mut |step| self.step(cwd, step), base, sides)
    }

    fn new(source: &[u8]) -> Result<Self, String> {
        let path = super::platform::git_path(source).map_err(|error| error.to_string())?;
        if !Path::new(path).is_absolute() {
            return Err("Git did not name an absolute object directory".into());
        }
        // Git's alternate list uses C quoting. Octal escapes preserve non-UTF-8
        // paths and keep path separators such as ':' from starting a new entry.
        use std::fmt::Write as _;
        let mut alternate = String::from("\"");
        for byte in source {
            write!(alternate, "\\{byte:03o}").unwrap();
        }
        alternate.push('"');
        Ok(Self {
            scratch: merge_scratch("prefrontal-merge-").map_err(|error| {
                format!("could not create a scratch Git object directory: {error}")
            })?,
            alternate: alternate.into(),
        })
    }

    fn apply(&self, command: &mut Command) {
        command
            .env(
                "GIT_OBJECT_DIRECTORY",
                prefrontal_process::git_path(self.scratch.path()).as_os_str(),
            )
            .env("GIT_ALTERNATE_OBJECT_DIRECTORIES", &self.alternate);
        // A merge can need throwaway commits, also where Git has no identity.
        for role in ["AUTHOR", "COMMITTER"] {
            command
                .env(format!("GIT_{role}_NAME"), "Prefrontal")
                .env(format!("GIT_{role}_EMAIL"), "prefrontal@localhost");
        }
    }
}

const DIRTY_STATUS_ARGS: &[&str] = &["status", "--porcelain", "--untracked-files=all"];

#[cfg(any(test, feature = "test-support"))]
mod status_observer {
    use std::{
        collections::HashMap,
        sync::{Arc, LazyLock, Mutex},
    };

    type Observer = Arc<dyn Fn() + Send + Sync>;
    static OBSERVERS: LazyLock<Mutex<HashMap<String, Observer>>> = LazyLock::new(Default::default);

    pub fn observe_dirty_status_for_tests(
        path: &str,
        observe: impl Fn() + Send + Sync + 'static,
    ) -> impl Drop {
        struct Guard(String);
        impl Drop for Guard {
            fn drop(&mut self) {
                OBSERVERS.lock().unwrap().remove(&self.0);
            }
        }

        let prior = OBSERVERS
            .lock()
            .unwrap()
            .insert(path.to_owned(), Arc::new(observe));
        assert!(prior.is_none(), "dirty status already observed for {path}");
        Guard(path.to_owned())
    }

    pub(super) fn call(path: &str) {
        let observe = OBSERVERS.lock().unwrap().get(path).cloned();
        if let Some(observe) = observe {
            observe();
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub use status_observer::observe_dirty_status_for_tests;

/// List every untracked file, not just its enclosing directory: completion checks
/// whether each declared path is dirty. Override the user's untracked-files setting.
pub fn read_worktree_dirty_status(worktree_path: &str) -> Option<String> {
    #[cfg(any(test, feature = "test-support"))]
    status_observer::call(worktree_path);
    super::git(worktree_path, DIRTY_STATUS_ARGS).ok()
}

pub(crate) fn read_worktree_dirty_status_until(
    worktree_path: &str,
    deadline: Instant,
) -> Option<String> {
    let out = super::git_raw_until(worktree_path, DIRTY_STATUS_ARGS, deadline).ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Add a linked checkout without giving Git for Windows a verbatim path.
pub(super) fn add(
    repo_root: &str,
    destination: &str,
    options: &[&str],
    start_point: &str,
) -> Result<String, WorktreeError> {
    let _operation =
        super::checkout_lock::CheckoutOperation::claim(destination).map_err(WorktreeError::Git)?;
    #[cfg(windows)]
    check_linked_git_dir(repo_root, destination)?;

    let path = git_path_str(destination);
    let mut args = vec!["worktree", "add"];
    args.extend_from_slice(options);

    // Git's internal checkout subprocess receives `<destination>/.git` in
    // GIT_DIR. For deep destinations, start the same reset in the new checkout
    // so Git can discover its .git file. Pool creation already defers checkout.
    let reset_here = cfg!(windows)
        && !options.contains(&"--no-checkout")
        && path.len() + "/.git".len() > WINDOWS_GIT_DIR_LIMIT;
    if reset_here {
        args.push("--no-checkout");
    }
    args.extend([path.as_ref(), start_point]);
    let output = super::git(repo_root, &args).map_err(WorktreeError::Git)?;
    if reset_here {
        if let Err(error) = super::git(destination, &["reset", "--hard", "--no-recurse-submodules"])
        {
            let _ = super::git(repo_root, &["worktree", "remove", "--force", &path]);
            return Err(WorktreeError::Git(error));
        }
    }
    Ok(output)
}

#[cfg(windows)]
fn check_linked_git_dir(repo_root: &str, destination: &str) -> Result<(), WorktreeError> {
    let common = super::git(
        repo_root,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .map_err(WorktreeError::Git)?;
    let admin_root = Path::new(&common).join("worktrees");
    let name = Path::new(destination)
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| WorktreeError::Git("worktree path has no final component".into()))?;
    let mut admin_path = admin_root.join(name);
    // Git appends a decimal suffix (starting at 1) if the directory name is taken.
    for suffix in 1.. {
        match std::fs::symlink_metadata(&admin_path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
            Err(error) => return Err(WorktreeError::Io(error.to_string())),
            Ok(_) => admin_path.set_file_name(format!("{name}{suffix}")),
        }
    }
    let bytes = git_path_str(admin_path.to_str().expect("UTF-8 worktree paths")).len();
    if bytes > WINDOWS_GIT_DIR_LIMIT {
        return Err(WorktreeError::LinkedGitDirTooLong {
            bytes,
            limit: WINDOWS_GIT_DIR_LIMIT,
        });
    }
    Ok(())
}
