//! Child processes must not inherit the daemon's macOS TCC responsibility.
//!
//! On macOS each child is disclaimed (`responsibility_spawnattrs_setdisclaim`)
//! before it executes. Rust does not expose posix_spawn attributes, so this
//! crate defines `posix_spawnp` itself; the linker binds std's own call to that
//! definition, which adds the attribute to the spawns these builders arm. std
//! keeps creating those children with posix_spawn, without fork(), and still
//! owns pipe setup, cwd, process groups, spawn-error reporting and the native
//! Child handle (including Tokio's kill-on-drop). Spawns std must fork for
//! take a pre_exec hook that re-executes the child disclaimed through
//! POSIX_SPAWN_SETEXEC. The checks that keep any child from executing
//! undisclaimed are described in the `macos` module.

#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::{
    borrow::Cow,
    env,
    ffi::{OsStr, OsString},
    io,
    path::{Path, PathBuf},
    process::{Child, ExitStatus, Output, Stdio},
    sync::Mutex,
};

mod cpu_time;
pub use cpu_time::self_cpu_time;

mod git;
pub use git::{
    git_path, git_path_str, git_relative_key, native_git_command, GitDeveloperToolsUnavailable,
};
#[cfg(target_os = "macos")]
mod git_macos;

#[cfg(windows)]
mod git_shells;
#[cfg(windows)]
pub use git_shells::{git_shells, git_shells_with_path, GitShells};

mod paths;
pub use paths::{path_starts_with, paths_equal, strip_windows_verbatim_prefix};

#[cfg(any(unix, windows))]
mod tree;
#[cfg(any(unix, windows))]
pub use tree::{process_is_alive, unreaped_children, ChildTree, Reap, StopPolicy, TermStep};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::{
    filetime_to_unix_millis, windows_boot_time, windows_process_start_time, WindowsLoadProbe,
};
#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "macos")]
pub use macos::{native_route_status, native_route_verified};

/// A spawn refused because libSystem lacks a function needed to keep the
/// child from inheriting the daemon's TCC responsibility. It arrives as the
/// inner error of an `io::Error` of kind `Unsupported`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisclaimUnavailable {
    symbol: &'static str,
}

impl DisclaimUnavailable {
    /// The libSystem symbol that could not be resolved.
    pub fn symbol(&self) -> &'static str {
        self.symbol
    }
}

impl std::fmt::Display for DisclaimUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "libSystem's {} is unavailable, so a child cannot be disclaimed of the daemon's \
             TCC responsibility; refusing to spawn",
            self.symbol
        )
    }
}

impl std::error::Error for DisclaimUnavailable {}

fn inherited_environment_key(key: &OsStr) -> bool {
    #[cfg(windows)]
    return key.to_str().is_some_and(|key| {
        [
            "PATH",
            "HOME",
            "TMPDIR",
            "LANG",
            "USER",
            "LOGNAME",
            "SystemRoot",
            "SystemDrive",
            "windir",
            "ComSpec",
            "PATHEXT",
            "TEMP",
            "TMP",
        ]
        .iter()
        .any(|allowed| key.eq_ignore_ascii_case(allowed))
            || key
                .as_bytes()
                .get(..3)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"LC_"))
    });
    #[cfg(not(windows))]
    key.to_str().is_some_and(|key| {
        matches!(
            key,
            "PATH" | "HOME" | "TMPDIR" | "LANG" | "USER" | "LOGNAME"
        ) || key.starts_with("LC_")
    })
}

fn subc_environment_key(key: &OsStr) -> bool {
    key.as_encoded_bytes()
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"SUBC_"))
}

fn git_on_path(path: &OsStr) -> Option<PathBuf> {
    let file = if cfg!(windows) { "git.exe" } else { "git" };
    env::split_paths(path)
        .filter(|dir| !dir.as_os_str().is_empty())
        .filter_map(|dir| std::path::absolute(dir.join(file)).ok())
        .find(|git| {
            let Ok(meta) = git.metadata() else {
                return false;
            };
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if meta.permissions().mode() & 0o111 == 0 {
                    return false;
                }
            }
            meta.is_file()
        })
}

fn default_program(program: &OsStr) -> Cow<'_, OsStr> {
    type GitPath = Option<(OsString, Option<PathBuf>)>;
    static GIT: Mutex<GitPath> = Mutex::new(None);
    if program != "git" {
        return Cow::Borrowed(program);
    }
    let Some(path) = env::var_os("PATH") else {
        return Cow::Borrowed(program);
    };
    // An absolute program lets macOS use posix_spawn even with a cleared environment.
    let mut cache = GIT.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if !cache.as_ref().is_some_and(|(cached, _)| *cached == path) {
        let git = git_on_path(&path);
        *cache = Some((path, git));
    }
    cache
        .as_ref()
        .and_then(|(_, git)| git.as_ref())
        .map_or(Cow::Borrowed(program), |git| {
            Cow::Owned(git.clone().into_os_string())
        })
}

// Keep the native command private: a builder chain must not escape to an
// undisclaimed spawn. Both wrappers retain the native Child types.
macro_rules! command {
    ($name:ident, $inner:ty) => {
        #[derive(Debug)]
        pub struct $name {
            inner: $inner,
            #[cfg(target_os = "macos")]
            bare_program: Option<OsString>,
            #[cfg(target_os = "macos")]
            git_executable: bool,
            #[cfg(target_os = "macos")]
            clear_env: bool,
            // The image the builder's single SETEXEC hook execs; replaced, not
            // stacked, when a reused builder spawns again.
            #[cfg(target_os = "macos")]
            slot: std::sync::Arc<macos::ImageSlot>,
            // Set once the native builder carries the SETEXEC hook. std then
            // always forks, so every later spawn must take the hooked route.
            #[cfg(target_os = "macos")]
            hooked: bool,
            // Start the child in a new session (see Command::setsid).
            #[cfg(unix)]
            setsid: bool,
            // Which of stdin, stdout and stderr the caller set explicitly, so
            // output() can apply std's defaults to the others.
            #[cfg(target_os = "macos")]
            stdio_set: [bool; 3],
        }

        impl $name {
            pub fn new(program: impl AsRef<OsStr>) -> Self {
                Self::with_search_path(default_program(program.as_ref()))
            }

            /// Resolve a bare program using the child PATH rather than pinning Git
            /// to the host PATH. Use when the caller supplies its own search path.
            pub fn with_search_path(program: impl AsRef<OsStr>) -> Self {
                #[cfg(target_os = "macos")]
                let (inner, bare_program) = macos::command(program.as_ref());
                let mut builder = Self {
                    #[cfg(target_os = "macos")]
                    inner: <$inner>::from(inner),
                    #[cfg(not(target_os = "macos"))]
                    inner: <$inner>::new(program),
                    #[cfg(target_os = "macos")]
                    bare_program,
                    #[cfg(target_os = "macos")]
                    git_executable: false,
                    #[cfg(target_os = "macos")]
                    clear_env: false,
                    #[cfg(target_os = "macos")]
                    slot: Default::default(),
                    #[cfg(target_os = "macos")]
                    hooked: false,
                    #[cfg(unix)]
                    setsid: false,
                    #[cfg(target_os = "macos")]
                    stdio_set: [false; 3],
                };
                builder
                    .env_clear()
                    .envs(env::vars_os().filter(|(key, _)| inherited_environment_key(key)));
                builder
            }
            pub fn arg(&mut self, arg: impl AsRef<OsStr>) -> &mut Self {
                self.inner.arg(arg);
                self
            }
            pub fn args<I, S>(&mut self, args: I) -> &mut Self
            where
                I: IntoIterator<Item = S>,
                S: AsRef<OsStr>,
            {
                self.inner.args(args);
                self
            }
            pub fn env(&mut self, key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) -> &mut Self {
                let key = key.as_ref();
                if !subc_environment_key(key) {
                    self.inner.env(key, value);
                }
                self
            }
            pub fn envs<I, K, V>(&mut self, vars: I) -> &mut Self
            where
                I: IntoIterator<Item = (K, V)>,
                K: AsRef<OsStr>,
                V: AsRef<OsStr>,
            {
                for (key, value) in vars {
                    self.env(key, value);
                }
                self
            }
            pub fn env_remove(&mut self, key: impl AsRef<OsStr>) -> &mut Self {
                self.inner.env_remove(key);
                self
            }
            pub fn env_clear(&mut self) -> &mut Self {
                self.inner.env_clear();
                #[cfg(target_os = "macos")]
                {
                    self.clear_env = true;
                }
                self
            }
            pub fn current_dir(&mut self, dir: impl AsRef<Path>) -> &mut Self {
                self.inner.current_dir(dir);
                self
            }
            pub fn stdin(&mut self, stdio: impl Into<Stdio>) -> &mut Self {
                self.inner.stdin(stdio);
                #[cfg(target_os = "macos")]
                {
                    self.stdio_set[0] = true;
                }
                self
            }
            pub fn stdout(&mut self, stdio: impl Into<Stdio>) -> &mut Self {
                self.inner.stdout(stdio);
                #[cfg(target_os = "macos")]
                {
                    self.stdio_set[1] = true;
                }
                self
            }
            pub fn stderr(&mut self, stdio: impl Into<Stdio>) -> &mut Self {
                self.inner.stderr(stdio);
                #[cfg(target_os = "macos")]
                {
                    self.stdio_set[2] = true;
                }
                self
            }
            #[cfg(unix)]
            pub fn process_group(&mut self, group: i32) -> &mut Self {
                self.inner.process_group(group);
                self
            }
        }
    };
}

command!(Command, std::process::Command);
command!(AsyncCommand, tokio::process::Command);

#[cfg(all(test, unix))]
mod environment_tests {
    use super::*;

    #[test]
    fn non_module_children_see_only_allowlisted_and_explicit_environment() {
        const PROBE: &str = "PREFRONTAL_ENV_PROBE";
        const NONCE: &str = "SUBC_LAUNCH_NONCE";
        const KEY: &str = "PREFRONTAL_TEST_AMBIENT_KEY";
        if env::var_os(PROBE).is_none() {
            let result = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", "environment_tests::non_module_children_see_only_allowlisted_and_explicit_environment"])
                .env(PROBE, "1")
                .env(NONCE, "fixture-nonce")
                .env(KEY, "fixture-secret")
                .env("LC_CTYPE", "C")
                .output().unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stdout)
            );
            return;
        }
        assert_eq!(env::var(NONCE).unwrap(), "fixture-nonce");
        assert_eq!(env::var(KEY).unwrap(), "fixture-secret");
        let output = Command::new("/usr/bin/env")
            .env("PREFRONTAL_TEST_EXPLICIT", "kept")
            .env("SUBC_REGISTRATION_TOKEN", "not forwarded")
            .output()
            .unwrap();
        assert!(output.status.success());
        let child = String::from_utf8(output.stdout).unwrap();
        assert!(!child
            .lines()
            .any(|entry| entry.starts_with("SUBC_") || entry.starts_with(KEY)));
        assert!(child.lines().any(|entry| entry == "LC_CTYPE=C"));
        assert!(child
            .lines()
            .any(|entry| entry == "PREFRONTAL_TEST_EXPLICIT=kept"));
    }

    #[test]
    fn git_builder_pins_an_absolute_program() {
        let mut git = Command::new("git");
        assert!(Path::new(git.get_program()).is_absolute());
        assert!(git.arg("--version").output().unwrap().status.success());
    }
}

impl Command {
    /// Git for Windows' bash needs the exact quoted command line.
    #[cfg(windows)]
    pub fn raw_arg(&mut self, arg: impl AsRef<OsStr>) -> &mut Self {
        use std::os::windows::process::CommandExt;
        self.inner.raw_arg(arg);
        self
    }

    /// Starts the child in a new session (setsid(2)), so it leads its own
    /// session and process group and outlives the daemon's terminal session.
    /// The builder applies it itself: there is no caller pre_exec callback,
    /// because code run in the forked child before exec could exec an image
    /// that never received the TCC disclaim. A setsid failure is reported as
    /// the spawn error.
    #[cfg(unix)]
    pub fn setsid(&mut self) -> &mut Self {
        #[cfg(not(target_os = "macos"))]
        unsafe {
            self.inner.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        self.setsid = true;
        self
    }

    pub fn get_program(&self) -> &OsStr {
        #[cfg(target_os = "macos")]
        if let Some(program) = &self.bare_program {
            return program;
        }
        self.inner.get_program()
    }
    pub fn get_args(&self) -> std::process::CommandArgs<'_> {
        self.inner.get_args()
    }
    pub fn get_envs(&self) -> std::process::CommandEnvs<'_> {
        self.inner.get_envs()
    }
    pub fn get_current_dir(&self) -> Option<&Path> {
        self.inner.get_current_dir()
    }

    #[cfg(target_os = "macos")]
    fn prepare(&mut self) -> io::Result<Option<macos::Armed>> {
        macos::prepare(
            &mut self.inner,
            self.bare_program.as_deref(),
            self.git_executable,
            self.clear_env,
            self.setsid,
            &mut self.hooked,
            &self.slot,
        )
    }
    pub fn spawn(&mut self) -> io::Result<Child> {
        #[cfg(target_os = "macos")]
        {
            let armed = self.prepare()?;
            let mut child = self
                .inner
                .spawn()
                .map_err(|error| macos::spawn_error(armed.as_ref(), self.get_program(), error))?;
            if let Err(error) = macos::confirm(armed, child.id(), self.get_program()) {
                // std's own kill signals its stored pid; kill_rejected adds
                // the child's process group and refuses a non-positive pid.
                let _ = macos::kill_rejected(child.id());
                let _ = child.kill();
                let _ = child.wait();
                return Err(error);
            }
            Ok(child)
        }
        #[cfg(not(target_os = "macos"))]
        self.inner.spawn()
    }
    /// std's `output()` waits for the child before anything could check it, so
    /// on macOS this spawns, confirms the child is disclaimed, and only then
    /// collects its output. std's defaults apply to stdio the caller did not
    /// set: stdin null, stdout and stderr piped.
    pub fn output(&mut self) -> io::Result<Output> {
        #[cfg(target_os = "macos")]
        {
            let [stdin_set, stdout_set, stderr_set] = self.stdio_set;
            if !stdin_set {
                self.inner.stdin(Stdio::null());
            }
            if !stdout_set {
                self.inner.stdout(Stdio::piped());
            }
            if !stderr_set {
                self.inner.stderr(Stdio::piped());
            }
            let child = self.spawn();
            // Leave the builder as the caller configured it: unset stdio is
            // inherited by a later spawn() or status(), as in std.
            if !stdin_set {
                self.inner.stdin(Stdio::inherit());
            }
            if !stdout_set {
                self.inner.stdout(Stdio::inherit());
            }
            if !stderr_set {
                self.inner.stderr(Stdio::inherit());
            }
            child?.wait_with_output()
        }
        #[cfg(not(target_os = "macos"))]
        self.inner.output()
    }
    /// Spawn, confirm, then wait, as `output()`; stdio is inherited unless set.
    pub fn status(&mut self) -> io::Result<ExitStatus> {
        #[cfg(target_os = "macos")]
        {
            self.spawn()?.wait()
        }
        #[cfg(not(target_os = "macos"))]
        self.inner.status()
    }
}

// Configure only the native spawn flags. The ordinary spawn path still sets
// up quoting, environment and pipes, and prevents macOS from treating the
// daemon as responsible for the child's privacy-permission requests.
#[cfg(any(unix, windows))]
macro_rules! spawn_tree {
    ($builder:ty, $child:ty, $kill_on_drop:expr) => {
        impl $builder {
            /// Spawn the root in its own Unix group/session or Windows job.
            pub fn spawn_tree(&mut self) -> io::Result<ChildTree<$child>> {
                #[cfg(unix)]
                {
                    let kill_on_drop = ($kill_on_drop)(self);
                    if !self.setsid {
                        self.process_group(0);
                    }
                    Ok(tree::new_unix(self.spawn()?, kill_on_drop))
                }
                #[cfg(windows)]
                {
                    #[allow(unused_imports)] // Tokio has its own creation_flags method.
                    use std::os::windows::process::CommandExt;
                    use windows_sys::Win32::System::Threading::CREATE_SUSPENDED;

                    let job = tree::Job::new()?;
                    self.inner.creation_flags(CREATE_SUSPENDED);
                    let child = self.spawn();
                    // Neither wrapper exposes creation_flags to callers.
                    self.inner.creation_flags(0);
                    tree::new_windows(child?, job)
                }
            }
        }
    };
}

#[cfg(any(unix, windows))]
spawn_tree!(Command, Child, |_: &Command| false);
#[cfg(any(unix, windows))]
spawn_tree!(
    AsyncCommand,
    tokio::process::Child,
    |command: &AsyncCommand| { command.inner.get_kill_on_drop() }
);

impl AsyncCommand {
    #[cfg(target_os = "macos")]
    fn get_program(&self) -> &OsStr {
        self.bare_program
            .as_deref()
            .unwrap_or_else(|| self.inner.as_std().get_program())
    }

    pub fn kill_on_drop(&mut self, kill: bool) -> &mut Self {
        self.inner.kill_on_drop(kill);
        self
    }
    pub fn spawn(&mut self) -> io::Result<tokio::process::Child> {
        #[cfg(target_os = "macos")]
        {
            let armed = macos::prepare(
                self.inner.as_std_mut(),
                self.bare_program.as_deref(),
                self.git_executable,
                self.clear_env,
                self.setsid,
                &mut self.hooked,
                &self.slot,
            )?;
            // Tokio spawns through std synchronously on this thread, so the
            // armed marker reaches std's posix_spawnp call.
            let mut child = self
                .inner
                .spawn()
                .map_err(|error| macos::spawn_error(armed.as_ref(), self.get_program(), error))?;
            // A missing pid becomes 0, which confirm rejects and kill_rejected
            // refuses to signal.
            let pid = child.id().unwrap_or(0);
            if let Err(error) = macos::confirm(armed, pid, self.get_program()) {
                let _ = macos::kill_rejected(pid);
                // Tokio signals the child it tracks and its orphan queue reaps
                // it once the handle drops.
                let _ = child.start_kill();
                drop(child);
                return Err(error);
            }
            Ok(child)
        }
        #[cfg(not(target_os = "macos"))]
        self.inner.spawn()
    }
    pub async fn output(&mut self) -> io::Result<Output> {
        self.stdout(Stdio::piped()).stderr(Stdio::piped());
        self.spawn()?.wait_with_output().await
    }
    pub async fn status(&mut self) -> io::Result<ExitStatus> {
        self.spawn()?.wait().await
    }
}
