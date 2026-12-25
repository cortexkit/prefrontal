//! Shared scratch storage for workspace tests.
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Stdio;

pub use fake_tool::write_fake_tool;
pub use prefrontal_core_store::{
    scratch_root, set_fixture_modified, shared_scratch_root, ScratchDir,
};
pub use test_daemon::{current_test_exe, stage_disclaimed_binary};

mod fake_tool;
mod reply_fixture;
pub use reply_fixture::add_unknown_members;

/// Give an absolute mock path (a slash-prefixed literal) a drive on Windows.
/// Use scratch directories instead if the test needs to access the filesystem.
#[macro_export]
macro_rules! test_absolute_path {
    ($path:literal) => {
        if cfg!(windows) {
            concat!("C:", $path)
        } else {
            $path
        }
    };
}
/// Unlink a directory symlink, not its target.
pub fn remove_fixture_dir_symlink(path: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        std::fs::remove_dir(path)
    }
    #[cfg(not(windows))]
    {
        std::fs::remove_file(path)
    }
}

mod store_restart;
pub use store_restart::{copy_store_for_restart, prepare_store_restart};

#[cfg(unix)]
#[cfg(feature = "test-support")]
pub mod registration_fixture {
    //! Transfer an unnamed registration endpoint to an already spawned test child.
    //! The SDK refuses a named registration socket and verifies the peer PID, so
    //! the test daemon must create the socketpair, even when it doesn't spawn the child.

    use std::io::{self, IoSlice, IoSliceMut};
    use std::os::fd::AsFd;
    use std::os::unix::net::UnixStream;

    use rustix::net::{
        recvmsg, sendmsg, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags,
        SendAncillaryBuffer, SendAncillaryMessage, SendFlags,
    };

    pub fn send_endpoint(mailbox: &UnixStream, endpoint: &UnixStream) -> io::Result<()> {
        let mut buffer = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut control = SendAncillaryBuffer::new(&mut buffer);
        let descriptors = [endpoint.as_fd()];
        assert!(control.push(SendAncillaryMessage::ScmRights(&descriptors)));
        if sendmsg(
            mailbox,
            &[IoSlice::new(b"r")],
            &mut control,
            SendFlags::empty(),
        )? != 1
        {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "registration endpoint handoff",
            ));
        }
        Ok(())
    }

    pub fn receive_endpoint(mailbox: &UnixStream) -> io::Result<UnixStream> {
        let mut buffer = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut control = RecvAncillaryBuffer::new(&mut buffer);
        let mut byte = [0];
        let got = recvmsg(
            mailbox,
            &mut [IoSliceMut::new(&mut byte)],
            &mut control,
            RecvFlags::empty(),
        )?;
        let mut rights = control
            .drain()
            .filter_map(|message| match message {
                RecvAncillaryMessage::ScmRights(fds) => Some(fds),
                _ => None,
            })
            .flatten();
        let malformed = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "expected one registration endpoint",
            )
        };
        let fd = rights.next().ok_or_else(malformed)?;
        if got.bytes != 1 || byte != *b"r" || rights.next().is_some() {
            return Err(malformed());
        }
        rustix::io::fcntl_setfd(&fd, rustix::io::FdFlags::CLOEXEC)?;
        Ok(UnixStream::from(fd))
    }
}

/// The internal-disk root for executables copied before tests launch them.
///
/// macOS can stall while assessing unsigned executables below `/var/folders`,
/// and worker sandboxes only allow writes to their own `TMPDIR`. Prefer that
/// directory when it is safe; use `/tmp` when it is absent or unsafe.
#[cfg(unix)]
pub(crate) fn executable_staging_root() -> PathBuf {
    executable_staging_root_from(std::env::var_os("TMPDIR").as_deref())
}

#[cfg(unix)]
fn executable_staging_root_from(tmpdir: Option<&OsStr>) -> PathBuf {
    let tmpdir = tmpdir.map(PathBuf::from).filter(|path| {
        path.is_absolute() && !path.starts_with("/var/folders") && !resolves_under_var_folders(path)
    });
    tmpdir
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join("prefrontal-exec")
}

#[cfg(unix)]
fn resolves_under_var_folders(path: &Path) -> bool {
    std::fs::canonicalize(path).is_ok_and(|resolved| {
        resolved.starts_with("/var/folders") || resolved.starts_with("/private/var/folders")
    })
}

/// A directory under the executable staging root holding the given files at a
/// path derived from a SHA-256 hash of their names and bytes, so every test run
/// that asks for the same fakes gets the same files.
///
/// macOS assesses every newly created executable on its first run, and a test
/// that wrote a fresh fake `sudo` (or `ssh`, `runner.sh`, ...) into a per-run
/// directory paid that assessment on every run and kept syspolicyd busy. Here a
/// file is written only when it is missing or its bytes or mode differ, so an
/// unchanged fake is created once and then reused. Tests keep their own per-run
/// directories for any state they write; only the executables live here, and
/// callers must never write into or delete the returned directory.
///
/// Safe under parallel tests and processes: each file is written to a unique
/// temporary name in the same directory and renamed into place, so a reader
/// sees either the previous complete file or the new complete file.
#[cfg(unix)]
pub fn stable_executable_dir(files: &[(&str, &[u8])]) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicU64, Ordering};
    static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    use sha2::{Digest, Sha256};

    let mut hash = Sha256::new();
    for (name, contents) in files {
        hash.update((name.len() as u64).to_le_bytes());
        hash.update(name.as_bytes());
        hash.update((contents.len() as u64).to_le_bytes());
        hash.update(contents);
    }
    let dir = executable_staging_root().join(format!("{:x}", hash.finalize()));
    std::fs::create_dir_all(&dir)
        .unwrap_or_else(|error| panic!("create {}: {error}", dir.display()));
    for (name, contents) in files {
        assert!(
            !name.is_empty() && !name.contains('/') && !name.starts_with('.'),
            "stable executable name must be a plain file name, got {name:?}"
        );
        let path = dir.join(name);
        let current = std::fs::metadata(&path)
            .ok()
            .filter(|metadata| metadata.permissions().mode() & 0o777 == 0o755)
            .and_then(|_| std::fs::read(&path).ok());
        if current.as_deref() == Some(*contents) {
            continue;
        }
        let staged = dir.join(format!(
            ".{name}.{}.{}.tmp",
            std::process::id(),
            TEMP_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&staged, contents)
            .unwrap_or_else(|error| panic!("write {}: {error}", staged.display()));
        std::fs::set_permissions(&staged, std::fs::Permissions::from_mode(0o755))
            .unwrap_or_else(|error| panic!("chmod {}: {error}", staged.display()));
        std::fs::rename(&staged, &path)
            .unwrap_or_else(|error| panic!("rename into {}: {error}", path.display()));
    }
    dir
}

/// The path of one stable executable; see [`stable_executable_dir`].
#[cfg(unix)]
pub fn stable_executable(name: &str, contents: impl AsRef<[u8]>) -> PathBuf {
    stable_executable_dir(&[(name, contents.as_ref())]).join(name)
}

/// Every ambient root a test-spawned `ck-subc` daemon (and the modules it
/// supervises) resolves from its environment, each redirected under `scratch`.
///
/// A spawned daemon derives its own paths from the environment, so a test that
/// isolates only the connection file still lets the daemon write into the
/// operator's production data home: fixture lines can otherwise appear in the
/// `~/.local/share/cortexkit/run/logs/subc.<date>.log` that `ck module logs`
/// and the doctors read. The roots below are enumerated from the
/// sibling subconscious checkout, not guessed:
///
/// - `XDG_DATA_HOME` → `subc-daemon/src/daemon_config.rs::default_data_home`:
///   the daemon run dir `<data>/cortexkit/run` and therefore
///   `run/logs/subc.<date>.log` (`subc-core/src/main.rs`), the default
///   per-module storage home, and the setup apply/upgrade roots in
///   `subc-core/src/setup/`. This is the variable that covers the log leak;
/// `XDG_RUNTIME_DIR` and `XDG_CONFIG_HOME` do not.
/// - `HOME` → the fallback for every resolution above, plus connection-file
///   discovery (`subc-transport/src/connection_file.rs`) and the cache home.
/// - `XDG_CONFIG_HOME` → daemon config discovery (`subc.jsonc`,
///   `daemon_config.rs`).
/// - `XDG_RUNTIME_DIR` → the connection-file location
///   (`subc-daemon/src/bootstrap.rs`, `connection_file.rs`).
/// - `XDG_CACHE_HOME` → the update cache (`subc-core/src/setup/update_cache.rs`).
/// - `TMPDIR` → `env::temp_dir()`, the connection-file fallback when
///   `XDG_RUNTIME_DIR` is unset, and any module temp writes.
/// - `XDG_STATE_HOME` → nothing in the sibling reads it today; fenced so a
///   future reader cannot silently land in the operator's state home.
/// - `PREFRONTAL_WORKTREE_ROOT` → core's `WorktreesConfig::default`: an
///   explicit scratch container for task/pool worktrees and hydrated caches.
///
/// Apply the returned pairs with `.envs(...)` on the daemon's `Command`
/// (works for both `std::process::Command` and `tokio::process::Command`),
/// before the test's own `.env(...)` arguments. The subdirectories are created
/// here so every root exists before the daemon boots. The directory names
/// (`config`, `runtime`, `data`, ...) match what the e2e rigs already used, so
/// a rig's existing paths stay valid. Tests do not call this directly to spawn
/// a daemon: they go through [`SubcDaemonBinary::command`], which applies it,
/// and `scripts/subc-daemon-env.py` refuses any test source that locates or
/// spawns the subc binary any other way.
/// The (variable, subdirectory) pairs [`fenced_subc_daemon_env`] redirects.
const FENCED_SUBC_ROOTS: &[(&str, &str)] = &[
    ("HOME", "home"),
    // Keep platform APIs and the daemon's Windows fallbacks inside the rig,
    // even if a test deliberately removes its XDG overrides.
    #[cfg(windows)]
    ("USERPROFILE", "home"),
    #[cfg(windows)]
    ("APPDATA", "appdata"),
    #[cfg(windows)]
    ("LOCALAPPDATA", "localappdata"),
    ("XDG_DATA_HOME", "data"),
    ("XDG_CONFIG_HOME", "config"),
    ("XDG_STATE_HOME", "state"),
    ("XDG_CACHE_HOME", "cache"),
    ("XDG_RUNTIME_DIR", "runtime"),
    ("TMPDIR", "tmp"),
    // Supervised core binaries are production builds, so their worktree config
    // must be explicit rather than relying on the unit-test resolver guard.
    ("PREFRONTAL_WORKTREE_ROOT", "worktrees"),
];

/// Environment key to override in tests of legacy user-relative paths.
pub const NATIVE_USER_HOME_ENV: &str = if cfg!(windows) { "USERPROFILE" } else { "HOME" };

/// The directory a fenced ambient root resolves to under `scratch`. A test
/// that asserts where the fenced daemon (or a supervised module) puts things
/// computes the expectation from here instead of duplicating the mapping.
///
/// Panics on a variable the fence does not set: a typo must fail loudly, not
/// silently compare against a path nothing writes to.
pub fn fenced_subc_env_dir(scratch: &Path, var: &str) -> PathBuf {
    FENCED_SUBC_ROOTS
        .iter()
        .find(|(name, _)| *name == var)
        .map(|(_, dir)| scratch.join(dir))
        .unwrap_or_else(|| panic!("{var} is not a fenced subc daemon env root"))
}

pub fn fenced_subc_daemon_env(scratch: &Path) -> Vec<(OsString, OsString)> {
    FENCED_SUBC_ROOTS
        .iter()
        .map(|(var, dir)| {
            let path = scratch.join(dir);
            std::fs::create_dir_all(&path).unwrap_or_else(|error| {
                panic!("create fenced {var} at {}: {error}", path.display())
            });
            (OsString::from(var), path.into_os_string())
        })
        .collect()
}

/// The `ck-subc` daemon binary, built from the sibling `subconscious` checkout.
///
/// This is the only way a workspace test obtains the daemon binary, and
/// [`SubcDaemonBinary::command`] is the only way to run it: the path is not
/// exposed, so every test-spawned daemon gets the ambient-root fence from
/// [`fenced_subc_daemon_env`]. Before this type existed each e2e rig built the
/// binary and constructed its own `Command`, and a rig that forgot the fence
/// wrote its whole run into the operator's production
/// `~/.local/share/cortexkit/run/logs/subc.<date>.log`.
/// `scripts/subc-daemon-env.py` refuses Rust sources outside this crate that
/// name the binary, so a new rig cannot go back to building it by hand.
#[derive(Debug, Clone)]
pub struct SubcDaemonBinary {
    path: PathBuf,
}

mod sibling_cache;
mod test_daemon;
pub use sibling_cache::{
    build_sibling_binary, cached_sibling_binary, cached_sibling_binary_with_target,
    pinned_sibling_build_revision, sibling_build_revision, sibling_cache_root, sibling_revision,
    CachedSiblingBinary,
};
pub use test_daemon::{stage_test_binary, TestDaemon, TestDaemonCommand};

const SUBC_DAEMON_BIN: &str = "ck-subc";
const SUBC_TEST_DAEMON_BIN: &str = "ck-subc-under-test";

impl SubcDaemonBinary {
    /// Build the daemon that supports scripted prompts and operator-app route stamps.
    pub fn build_with_test_support() -> Self {
        Self::try_build_with_test_support().unwrap_or_else(|reason| panic!("{reason}"))
    }

    /// Build the test daemon, or explain that the sibling checkout is absent.
    pub fn try_build_with_test_support() -> Result<Self, String> {
        let repo = sibling_checkout("subconscious")?;
        let revision = sibling_build_revision(&repo, &sibling_revision(&repo));
        let path = cached_sibling_binary(
            "subconscious-test-support",
            &revision,
            SUBC_TEST_DAEMON_BIN,
            |target| {
                let status = sibling_cargo_build(&repo, target, SUBC_TEST_DAEMON_BIN)
                    .args(["--features", "test-support"])
                    .status()
                    .expect("build daemon with test support");
                assert!(status.success(), "building daemon with test support failed");
                assert_eq!(
                    sibling_build_revision(&repo, &sibling_revision(&repo)),
                    revision,
                    "sibling changed during build; retry with the new revision"
                );
            },
        );
        Ok(Self { path })
    }

    /// Build the daemon, panicking when the sibling checkout is missing.
    pub fn build() -> Self {
        Self::try_build().unwrap_or_else(|reason| panic!("{reason}"))
    }

    /// Build the daemon, or explain why the sibling checkout could not be
    /// found so a caller that tolerates its absence can skip. A checkout that
    /// exists but fails to build still panics: that is a real failure.
    pub fn try_build() -> Result<Self, String> {
        let repo = sibling_checkout("subconscious")?;
        let path = build_sibling_binary(&repo, "subconscious", SUBC_DAEMON_BIN);
        Ok(Self { path })
    }

    /// A `Command` for the daemon with every ambient root redirected under
    /// `scratch`; see [`fenced_command`] for the full environment it gets.
    ///
    /// The returned builder always owns the daemon's process tree. A pipe
    /// watcher on Unix and a kill-on-close job on Windows also tear down the
    /// daemon if the harness is killed.
    pub fn command(&self, scratch: &Path) -> TestDaemonCommand {
        TestDaemonCommand::new(&self.path, scratch)
    }
}

/// Variables copied from the test process into a fenced command, when set.
/// Everything else in the test process's environment is dropped.
///
/// The daemon passes its environment on to every supervised module, including
/// Insula and Prefrontal. Redirecting home and data roots alone would still
/// expose ambient credentials, so the command starts with a cleared environment:
///
/// - `PATH`: the daemon and modules spawn `git`, `sh` and other tools by name.
/// - `LANG`, `LANGUAGE`, `LC_*` (the names below): locale for spawned tools
///   and prefrontal's own `LANG`/`LC_ALL` reads, so output parsing sees the
///   same locale the test process does.
/// - `TZ`: used for local-time rendering.
/// - `USER`, `LOGNAME`: POSIX identity, read by prefrontal (`USER`) and by
///   tools such as git and ssh; not a credential.
/// - `RUST_BACKTRACE`: so a module that panics inside a rig prints a usable
///   trace in the test output.
/// - `CORTEXKIT_CKDEV_ROOT`: the lane's immutable executable cache, shared by
///   nested test processes even when their scratch directories differ.
/// - `SystemRoot` (Windows only): socket initialisation fails without it.
///
/// A new entry must not be credential-shaped: anything here reaches every
/// supervised module. A rig that needs a module to see some other variable
/// sets it explicitly with `.env(...)` or in the module's `subc.jsonc` env.
const FENCED_PASSTHROUGH_ENV: &[&str] = &[
    "PATH",
    "LANG",
    "LANGUAGE",
    "LC_ALL",
    "LC_CTYPE",
    "LC_COLLATE",
    "LC_MESSAGES",
    "LC_NUMERIC",
    "LC_TIME",
    "LC_MONETARY",
    "TZ",
    "USER",
    "LOGNAME",
    "RUST_BACKTRACE",
    "CORTEXKIT_CKDEV_ROOT",
    #[cfg(windows)]
    "SystemRoot",
];

/// A `cargo build --locked --bin <bin>` run inside the sibling checkout `repo`,
/// building into `target_dir` (a prefrontal-owned directory, so the build never
/// contends with the sibling owner's own cargo lock).
///
/// `--locked` is what keeps the build from editing the sibling's tree: without
/// it Cargo re-resolves and rewrites the sibling's tracked `Cargo.lock`
/// whenever that lock lags the sibling's path dependencies.
/// With it, a stale sibling lock fails the build loudly and the file is left
/// alone; the fix then belongs in the sibling repo.
pub fn sibling_cargo_build(repo: &Path, target_dir: &Path, bin: &str) -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO"));
    command
        .current_dir(repo)
        .args(["build", "--locked", "--bin", bin])
        .env("CARGO_TARGET_DIR", target_dir);
    command
}

/// Execute `binary --version` once through [`fenced_command`], discarding
/// the output and the result.
///
/// A freshly built binary stalls in macOS Gatekeeper assessment on its first
/// exec, so e2e rigs warm each module binary before starting a clock. The
/// warm exec goes through the fence like every other spawn, so no exec of a
/// module binary ever sees the operator's environment.
pub fn warm_exec_fenced(binary: &Path) {
    let scratch = ScratchDir::new("warm-exec");
    let _ = fenced_command(binary, scratch.path())
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

/// A `Command` for `program` whose environment is exactly the fenced ambient
/// roots under `scratch` (see [`fenced_subc_daemon_env`]) plus the allowlist
/// in [`FENCED_PASSTHROUGH_ENV`]. The environment is cleared first, so API
/// keys, tokens, `SUBC_MODULE_ID`/`SUBC_LAUNCH_NONCE` (the identity of a module
/// the test process may itself be running under) and anything else in the
/// operator's shell never reach the child or the modules it supervises.
///
/// Tests that spawn another supervised binary directly can use the same
/// environment fence as [`SubcDaemonBinary::command`].
pub fn fenced_command(program: impl AsRef<OsStr>, scratch: &Path) -> std::process::Command {
    let program = stage_test_binary(Path::new(program.as_ref()));
    let mut command = std::process::Command::new(program);
    command.env_clear().envs(fenced_test_env(scratch));
    command
}

fn fenced_test_env(scratch: &Path) -> impl Iterator<Item = (OsString, OsString)> {
    FENCED_PASSTHROUGH_ENV
        .iter()
        .filter_map(|name| std::env::var_os(name).map(|value| (OsString::from(*name), value)))
        .chain(fenced_subc_daemon_env(scratch))
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// `<workspace>/target/sibling-target/<name>`, created if missing: the
/// prefrontal-owned directory where test rigs put anything they build from
/// the sibling checkout `name`.
///
/// Building in the sibling's own `target/` contends with that repo owner's
/// Cargo lock and writes into another repository's tree.
pub fn sibling_target_dir(name: &str) -> PathBuf {
    let dir = workspace_root().join("target/sibling-target").join(name);
    std::fs::create_dir_all(&dir)
        .unwrap_or_else(|error| panic!("create {}: {error}", dir.display()));
    dir
}

/// The sibling checkout `name`: `<workspace>/../<name>`, or, from a linked
/// git worktree with no sibling next to it, the sibling of the primary
/// checkout the worktree belongs to. Canonicalized.
pub fn sibling_checkout(name: &str) -> Result<PathBuf, String> {
    let workspace = workspace_root();
    let direct = workspace.join("..").join(name);
    let primary_checkout_sibling = || {
        let marker = std::fs::read_to_string(workspace.join(".git")).ok()?;
        let git_dir = PathBuf::from(marker.trim().strip_prefix("gitdir: ")?);
        let primary_checkout = git_dir
            .ancestors()
            .find(|path| path.file_name().is_some_and(|name| name == ".git"))?
            .parent()?;
        Some(primary_checkout.parent()?.join(name))
    };
    [Some(direct.clone()), primary_checkout_sibling()]
        .into_iter()
        .flatten()
        .find(|path| path.exists())
        .and_then(|path| path.canonicalize().ok())
        .ok_or_else(|| {
            format!(
                "sibling {name} repo must exist (looked at {})",
                direct.display()
            )
        })
}

/// Read-only Git queries on a checkout explicitly snapshotted by the harness.
/// Runner snapshots can belong to a different OS user. Trust only this exact
/// canonical repository for this invocation, never a wildcard or saved config.
pub fn snapshot_git_command(repo: &Path) -> std::process::Command {
    let repo = repo
        .canonicalize()
        .unwrap_or_else(|error| panic!("resolve snapshot repository {}: {error}", repo.display()));
    let repo = prefrontal_process::git_path(&repo);
    assert!(
        !repo.to_string_lossy().contains('*'),
        "snapshot repository must be an exact path: {}",
        repo.display()
    );
    let mut command = prefrontal_process::native_git_command();
    command
        .arg("-c")
        .arg(format!("safe.directory={}", repo.display()))
        .arg("-C")
        .arg(repo.as_ref());
    command
}

// These fixtures use Unix temp and device paths, `env(1)`, or executable mode bits.
#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn executable_staging_root_uses_internal_tmpdir() {
        assert_eq!(
            executable_staging_root_from(Some(OsStr::new("/worker/tmp"))),
            Path::new("/worker/tmp/prefrontal-exec")
        );
    }

    #[test]
    fn executable_staging_root_rejects_var_folders_tmpdir() {
        assert_eq!(
            executable_staging_root_from(Some(OsStr::new("/var/folders/ab/cd/T"))),
            Path::new("/tmp/prefrontal-exec")
        );
    }

    #[test]
    fn executable_staging_root_defaults_to_tmp_when_tmpdir_is_unset() {
        assert_eq!(
            executable_staging_root_from(None),
            Path::new("/tmp/prefrontal-exec")
        );
    }

    #[test]
    fn snapshot_git_command_trust_is_exact_and_does_not_persist() {
        let scratch = ScratchDir::new("snapshot-git-trust");
        assert!(std::process::Command::new("git")
            .arg("-C")
            .arg(scratch.path())
            .args(["init", "-q"])
            .status()
            .unwrap()
            .success());
        let mut untrusted = std::process::Command::new("git");
        untrusted
            .arg("-C")
            .arg(scratch.path())
            .args(["rev-parse", "--is-inside-work-tree"])
            .env("GIT_TEST_ASSUME_DIFFERENT_OWNER", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1");
        let output = untrusted.output().unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("dubious ownership"));
        let before = std::fs::read(scratch.path().join(".git/config")).unwrap();
        let output = snapshot_git_command(scratch.path())
            .args(["rev-parse", "--is-inside-work-tree"])
            .env("GIT_TEST_ASSUME_DIFFERENT_OWNER", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "true");
        assert_eq!(
            std::fs::read(scratch.path().join(".git/config")).unwrap(),
            before
        );
        assert!(!untrusted.output().unwrap().status.success());
    }

    /// The child's environment, as `NAME=value` lines printed by `env(1)`.
    fn child_env(command: &mut std::process::Command) -> Vec<String> {
        let output = command.output().expect("run env in the fenced command");
        assert!(output.status.success(), "env exited {:?}", output.status);
        String::from_utf8(output.stdout)
            .expect("env output is utf-8")
            .lines()
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn fenced_command_sets_platform_profile_roots() {
        let scratch = ScratchDir::new("fenced-profile-roots");
        let command = fenced_command(current_test_exe().unwrap(), scratch.path());
        for (key, dir) in [
            ("USERPROFILE", "home"),
            ("APPDATA", "appdata"),
            ("LOCALAPPDATA", "localappdata"),
        ] {
            let actual = command.get_envs().find_map(|(name, value)| {
                (name == key).then(|| value.map(PathBuf::from)).flatten()
            });
            let expected = scratch.path().join(dir);
            if cfg!(windows) {
                assert!(expected.is_dir());
                assert_eq!(actual, Some(expected));
            } else {
                assert_eq!(actual, None);
            }
        }
    }

    #[test]
    fn fenced_command_drops_ambient_variables_and_keeps_the_allowlist() {
        // Set in the test process, the way an operator's shell carries an API
        // key into `cargo test`. Names are unique to this test so no other
        // test reads them, which keeps the set_var harmless under parallelism.
        std::env::set_var("PREFRONTAL_TEST_LEAK_CANARY", "1");
        std::env::set_var("PREFRONTAL_TEST_CANARY_API_KEY", "sk-canary");
        std::env::set_var("SUBC_MODULE_ID", "canary-module");
        let scratch = ScratchDir::new("fenced-command-env");
        let lines =
            child_env(fenced_command("/usr/bin/env", scratch.path()).env("RIG_EXPLICIT", "kept"));
        let names: Vec<&str> = lines
            .iter()
            .filter_map(|line| line.split_once('=').map(|(name, _)| name))
            .collect();

        for leaked in [
            "PREFRONTAL_TEST_LEAK_CANARY",
            "PREFRONTAL_TEST_CANARY_API_KEY",
            "SUBC_MODULE_ID",
        ] {
            assert!(
                !names.contains(&leaked),
                "{leaked} reached the fenced child: {lines:?}"
            );
        }
        for name in &names {
            let fenced = FENCED_SUBC_ROOTS.iter().any(|(root, _)| root == name);
            assert!(
                fenced || FENCED_PASSTHROUGH_ENV.contains(name) || *name == "RIG_EXPLICIT",
                "{name} is neither fenced nor allowlisted but reached the child: {lines:?}"
            );
        }
        assert!(lines.contains(&format!(
            "PREFRONTAL_WORKTREE_ROOT={}",
            scratch.path().join("worktrees").display()
        )));
        // Positive controls: the fenced roots point into scratch, an
        // allowlisted variable the test process has still arrives, and a
        // rig's own `.env(...)` after the fence is honoured.
        let home = format!("HOME={}", scratch.path().join("home").display());
        assert!(lines.contains(&home), "{home} missing: {lines:?}");
        let path = std::env::var("PATH").expect("test process has PATH");
        assert!(
            lines.contains(&format!("PATH={path}")),
            "PATH not passed: {lines:?}"
        );
        assert!(lines.contains(&"RIG_EXPLICIT=kept".to_owned()), "{lines:?}");
        if let Ok(cache) = std::env::var("CORTEXKIT_CKDEV_ROOT") {
            assert!(
                lines.contains(&format!("CORTEXKIT_CKDEV_ROOT={cache}")),
                "{lines:?}"
            );
        }
    }

    #[test]
    fn sibling_cargo_build_fails_on_a_stale_lock_and_leaves_it_untouched() {
        // A dependency-free crate whose lock records an older version of the
        // package itself: an unlocked build silently rewrites that lock.
        let scratch = ScratchDir::new("sibling-locked-build");
        let repo = scratch.path().join("sibling");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::write(
            repo.join("Cargo.toml"),
            "[package]\nname = \"lockprobe\"\nversion = \"0.2.0\"\nedition = \"2021\"\n\n\
             [[bin]]\nname = \"lockprobe\"\npath = \"main.rs\"\n\n[workspace]\n",
        )
        .unwrap();
        std::fs::write(repo.join("main.rs"), "fn main() {}\n").unwrap();
        let lock = |version: &str| {
            format!("version = 3\n\n[[package]]\nname = \"lockprobe\"\nversion = \"{version}\"\n")
        };
        std::fs::write(repo.join("Cargo.lock"), lock("0.1.0")).unwrap();
        let target = scratch.path().join("target");
        let build = || {
            sibling_cargo_build(&repo, &target, "lockprobe")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .expect("run cargo")
        };

        assert!(
            !build().success(),
            "a stale sibling lock must fail the build"
        );
        assert_eq!(
            std::fs::read_to_string(repo.join("Cargo.lock")).unwrap(),
            lock("0.1.0"),
            "the sibling's Cargo.lock must not be rewritten"
        );
        // Control: the same crate with a current lock builds, so the failure
        // above is the stale lock and not a broken fixture.
        std::fs::write(repo.join("Cargo.lock"), lock("0.2.0")).unwrap();
        assert!(build().success(), "a current sibling lock must build");
    }

    #[test]
    fn stable_executable_from_eight_threads_leaves_one_file_with_the_right_bytes() {
        // Unique contents give a directory nothing else has written, so all eight
        // threads really race to create the same file instead of finding it.
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let contents = format!(
            "#!/bin/sh\n# parallel-safety probe {}-{nonce}\nexit 0\n",
            std::process::id()
        );
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let paths = (0..8)
            .map(|_| {
                let barrier = barrier.clone();
                let contents = contents.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    stable_executable("sudo", contents.as_bytes())
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>();
        assert!(paths.windows(2).all(|pair| pair[0] == pair[1]));
        let path = &paths[0];
        let dir = path.parent().unwrap();
        assert!(dir.starts_with(executable_staging_root()));
        let entries = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        assert_eq!(entries, vec![std::ffi::OsString::from("sudo")]);
        assert_eq!(std::fs::read(path).unwrap(), contents.as_bytes());
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o755
        );
        // Asking again returns the same file without rewriting it.
        let inode = std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(path).unwrap());
        assert_eq!(stable_executable("sudo", contents.as_bytes()), *path);
        assert_eq!(
            std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(path).unwrap()),
            inode
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// An empty folder for a checkout under test, removed when dropped.
pub struct TestCheckout(PathBuf);

impl TestCheckout {
    pub fn new() -> Self {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = scratch_root().join(format!(
            "core-reader-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestCheckout {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
