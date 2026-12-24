use prefrontal_process::{AsyncCommand, ChildTree, StopPolicy};
use std::{
    ffi::OsStr,
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    sync::OnceLock,
};

/// Return the running test executable, staging it internally only when it
/// resolves onto a mounted volume. Re-executing Cargo output on a removable
/// drive can block on macOS privacy prompts after each rebuild.
///
/// The path is cached per process, so concurrent self-spawning tests stage at
/// most one copy. Boot-volume executables are returned unchanged.
pub fn current_test_exe() -> std::io::Result<PathBuf> {
    static EXECUTABLE: OnceLock<PathBuf> = OnceLock::new();
    current_test_exe_cached(&EXECUTABLE, std::env::current_exe, |source| {
        cortexkit_test_support::ckdev_binary(source)
    })
}

fn current_test_exe_cached(
    cached: &OnceLock<PathBuf>,
    resolve: impl FnOnce() -> std::io::Result<PathBuf>,
    stage: impl FnOnce(&Path) -> PathBuf,
) -> std::io::Result<PathBuf> {
    if let Some(executable) = cached.get() {
        return Ok(executable.clone());
    }
    let source = resolve()?;
    Ok(cached
        .get_or_init(|| {
            if is_under_mounted_volume(&source) {
                let staged = stage(&source);
                refuse_mounted_volume_executable(&staged);
                staged
            } else {
                source
            }
        })
        .clone())
}

/// Copy a Cargo-built executable out of its build directory, under a `ckdev-*`
/// name, before a test launches it.
///
/// Cargo output can live on an external drive. If a test child or a supervised
/// module is launched directly from that drive, macOS may show a privacy prompt
/// and block directory listings there. Launch an internal cached copy instead.
///
/// `cortexkit_test_support::ckdev_binary` publishes a read-only,
/// content-addressed copy and names it `ckdev-*`. The test-daemon watcher
/// reserves the `ck-*` prefix for installed production services, so test
/// binaries use the distinct name. The copy keeps Apple's embedded ad-hoc
/// signature valid without re-signing. Run the final copy once with
/// `--version` to finish Gatekeeper's first-launch assessment before daemon
/// startup.
pub fn stage_disclaimed_binary(source: &Path) -> PathBuf {
    let staged = cortexkit_test_support::ckdev_binary(source);
    refuse_mounted_volume_executable(&staged);
    warm_exec_once(&staged);
    staged
}

fn warm_exec_once(executable: &Path) {
    static WARMED: std::sync::Mutex<std::collections::BTreeSet<PathBuf>> =
        std::sync::Mutex::new(std::collections::BTreeSet::new());
    let mut warmed = WARMED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !warmed.insert(executable.to_path_buf()) {
        return;
    }
    let _ = std::process::Command::new(executable)
        .arg("--version")
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap_or_else(|error| panic!("warm-exec {}: {error}", executable.display()));
}

/// Whether `path` resolves under `/Volumes`, where macOS mounts every volume
/// other than the boot volume (removable drives included). Symlinks are
/// resolved first, so `/Volumes/Macintosh HD/...` (a link to `/`) is not
/// counted while a link elsewhere that points onto a volume is. A path that
/// cannot be resolved, such as a bare program name looked up on `PATH`, is
/// judged as written.
pub(crate) fn is_under_mounted_volume(path: &Path) -> bool {
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut components = resolved.components();
    matches!(components.next(), Some(std::path::Component::RootDir))
        && components.next().is_some_and(|component| {
            component
                .as_os_str()
                .to_str()
                .is_some_and(|name| name.eq_ignore_ascii_case("Volumes"))
        })
}

/// Panic when a test daemon or disclaimed child would execute from a mounted
/// volume (see [`stage_disclaimed_binary`] for why that hangs the machine).
fn refuse_mounted_volume_executable(program: &Path) {
    assert!(
        !is_under_mounted_volume(program),
        "refusing to execute a test daemon from a mounted volume: {}; stage it with \
         prefrontal_test_support::stage_disclaimed_binary or stage_test_binary",
        program.display()
    );
}

/// Stage a `ck-*` fleet executable as a `ckdev-*` copy outside Cargo's output
/// directory (see [`stage_disclaimed_binary`]) before it is launched; any other
/// program is returned unchanged.
pub fn stage_test_binary(source: &Path) -> PathBuf {
    let name = source.file_name().unwrap().to_string_lossy();
    if !name.starts_with("ck-") {
        return source.to_path_buf();
    }
    stage_disclaimed_binary(source)
}

/// Private command builder: spawning cannot escape the daemon lifetime guard.
pub struct TestDaemonCommand(AsyncCommand);

// Test daemons need isolated loopback ports and scripted operator replies. Do
// not bypass the production process scrub for launch identity or credentials.
#[cfg(unix)]
const FIXTURE_SUBC_ENV: &[&str] = &[
    "SUBC_PORT",
    "SUBC_TEST_OPERATOR_SCRIPT",
    "SUBC_TEST_OPERATOR_EVENTS",
    "SUBC_TEST_OPERATOR_APP_HARNESS",
    "SUBC_TEST_CONFIG_GATE",
];

#[cfg(unix)]
const FIXTURE_SUBC_PREFIX: &str = "PREFRONTAL_TEST_DAEMON_ENV_";

#[cfg(unix)]
fn fixture_subc_key(key: &OsStr) -> Option<String> {
    let key = key.to_str()?;
    assert!(
        !key.starts_with(FIXTURE_SUBC_PREFIX),
        "reserved daemon watcher key: {key}"
    );
    FIXTURE_SUBC_ENV
        .contains(&key)
        .then(|| format!("{FIXTURE_SUBC_PREFIX}{key}"))
}

impl TestDaemonCommand {
    pub fn new(program: &Path, scratch: &Path) -> Self {
        let program = stage_test_binary(program);
        refuse_mounted_volume_executable(&program);
        #[cfg(unix)]
        let mut command = {
            let watcher = super::stable_executable(
                "ckdev-daemon-watch",
                include_bytes!("test-daemon-watch.py"),
            );
            let mut command = AsyncCommand::new("python3");
            command.arg(watcher).arg(program);
            command
        };
        #[cfg(windows)]
        let mut command = AsyncCommand::new(program);
        command
            .env_clear()
            .envs(super::fenced_test_env(scratch))
            .stdin(Stdio::piped())
            .kill_on_drop(true);
        Self(command)
    }

    pub fn env(&mut self, key: impl AsRef<OsStr>, value: impl AsRef<OsStr>) -> &mut Self {
        let key = key.as_ref();
        #[cfg(unix)]
        let forwarded = fixture_subc_key(key);
        #[cfg(unix)]
        let key = forwarded.as_deref().map_or(key, OsStr::new);
        self.0.env(key, value);
        self
    }
    pub fn arg(&mut self, arg: impl AsRef<OsStr>) -> &mut Self {
        self.0.arg(arg);
        self
    }
    pub fn args<I, S>(&mut self, args: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.0.args(args);
        self
    }
    pub fn env_remove(&mut self, key: impl AsRef<OsStr>) -> &mut Self {
        let key = key.as_ref();
        #[cfg(unix)]
        let forwarded = fixture_subc_key(key);
        #[cfg(unix)]
        let key = forwarded.as_deref().map_or(key, OsStr::new);
        self.0.env_remove(key);
        self
    }
    pub fn stdout(&mut self, stdio: impl Into<Stdio>) -> &mut Self {
        self.0.stdout(stdio);
        self
    }
    pub fn stderr(&mut self, stdio: impl Into<Stdio>) -> &mut Self {
        self.0.stderr(stdio);
        self
    }
    pub fn kill_on_drop(&mut self, enabled: bool) -> &mut Self {
        assert!(enabled, "test daemons must die with their harness");
        self
    }
    pub fn spawn(&mut self) -> std::io::Result<TestDaemon> {
        Ok(TestDaemon {
            tree: Some(self.0.spawn_tree()?),
            exit_status: None,
        })
    }
}

/// Owns the daemon's process tree and the pipe to its stdin. Drop is bounded
/// and synchronous so unwinding tears down the daemon before the test harness
/// deletes its files.
pub struct TestDaemon {
    tree: Option<ChildTree<tokio::process::Child>>,
    exit_status: Option<ExitStatus>,
}

impl TestDaemon {
    pub fn id(&self) -> Option<u32> {
        self.tree
            .as_ref()
            .and_then(ChildTree::<tokio::process::Child>::id)
    }
    pub fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        match self.tree.as_mut() {
            Some(tree) => {
                self.exit_status = tree.try_wait()?;
                Ok(self.exit_status)
            }
            None => self.stopped_status().map(Some),
        }
    }
    /// Close stdin and send TERM to the watcher on Unix. On Windows there is
    /// no TERM; stop the job immediately and wait at most 500 ms for it to empty.
    pub fn start_kill(&mut self) -> std::io::Result<()> {
        #[cfg(unix)]
        if let Some(tree) = self.tree.as_mut() {
            tree.stdin().take();
            let _ = tree.request_term();
        }
        #[cfg(windows)]
        self.stop_tree(StopPolicy::BOUNDED_PROCESS)?;
        Ok(())
    }
    pub async fn wait(&mut self) -> std::io::Result<ExitStatus> {
        match self.tree.as_mut() {
            Some(tree) => {
                let status = tree.wait().await?;
                self.exit_status = Some(status);
                Ok(status)
            }
            None => self.stopped_status(),
        }
    }
    /// On Unix, close stdin, send TERM to the watcher and await its exit. On
    /// Windows, force the whole job to stop without a grace period.
    pub async fn kill(&mut self) -> std::io::Result<()> {
        self.start_kill()?;
        self.wait().await.map(|_| ())
    }
    pub fn stop(&mut self) {
        let _ = self.stop_tree(StopPolicy::TEST_DAEMON);
    }

    fn stop_tree(&mut self, policy: StopPolicy) -> std::io::Result<()> {
        if let Some(mut tree) = self.tree.take() {
            tree.stdin().take();
            self.exit_status = tree.stop(policy)?.or(self.exit_status);
        }
        Ok(())
    }

    fn stopped_status(&self) -> std::io::Result<ExitStatus> {
        self.exit_status.ok_or_else(|| {
            std::io::Error::other("test daemon stopped without a collected exit status")
        })
    }
}

impl Drop for TestDaemon {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;
    use prefrontal_process::process_is_alive;
    use std::{
        fs,
        process::Command,
        time::{Duration, Instant},
    };

    const FIXTURE: [&str; 2] = ["--exact", "test_daemon::windows_tests::daemon_tree_fixture"];
    const ROLE: &str = "PREFRONTAL_TEST_DAEMON_TREE_ROLE";
    const PID_FILE: &str = "PREFRONTAL_TEST_DAEMON_TREE_PID_FILE";

    #[test]
    fn daemon_tree_fixture() {
        match std::env::var(ROLE).as_deref() {
            Ok("root") => {
                // Leave a descendant running when the daemon exits on EOF.
                drop(
                    Command::new(current_test_exe().unwrap())
                        .args(FIXTURE)
                        .env(ROLE, "descendant")
                        .stdin(Stdio::null())
                        .spawn()
                        .unwrap(),
                );
                std::io::read_to_string(std::io::stdin()).unwrap();
            }
            Ok("descendant") => {
                fs::write(
                    std::env::var_os(PID_FILE).unwrap(),
                    std::process::id().to_string(),
                )
                .unwrap();
                // A timeout also bounds cleanup if a regression leaks this child.
                std::thread::sleep(Duration::from_secs(30));
            }
            _ => (),
        }
    }

    #[tokio::test]
    async fn drop_stops_windows_daemon_descendant_after_root_exits() {
        let scratch = crate::ScratchDir::new("windows-daemon-tree");
        let pid_file = scratch.join("descendant.pid");
        let daemon = TestDaemonCommand::new(&current_test_exe().unwrap(), scratch.path())
            .args(FIXTURE)
            .env(ROLE, "root")
            .env(PID_FILE, &pid_file)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let pid = loop {
            if let Some(pid) = fs::read_to_string(&pid_file)
                .ok()
                .and_then(|pid| pid.parse().ok())
            {
                break pid;
            }
            assert!(
                Instant::now() < deadline,
                "daemon did not start its descendant"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(process_is_alive(pid));

        let started = Instant::now();
        drop(daemon);
        assert!(
            started.elapsed() < Duration::from_secs(6),
            "daemon Drop must stay bounded"
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while process_is_alive(pid) && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            !process_is_alive(pid),
            "daemon Drop leaked descendant {pid}"
        );
    }
}

#[cfg(test)]
mod current_test_exe_tests {
    use super::*;

    // These tests exercise Unix's `/Volumes` mount layout.
    #[cfg(unix)]
    #[test]
    fn mounted_test_exe_is_staged_once() {
        let cached = OnceLock::new();
        let source = PathBuf::from("/Volumes/synthetic-test-volume/test-program");
        let internal = PathBuf::from("/internal-test-cache/ckdev-test-program");
        let executable = current_test_exe_cached(
            &cached,
            || Ok(source.clone()),
            |path| {
                assert_eq!(path, source);
                internal.clone()
            },
        )
        .unwrap();
        assert_eq!(executable, internal);
        assert!(!is_under_mounted_volume(&executable));
        assert_eq!(
            current_test_exe_cached(
                &cached,
                || panic!("cached executable must not be resolved again"),
                |_| panic!("cached executable must not be staged again"),
            )
            .unwrap(),
            internal
        );
    }

    #[test]
    fn boot_volume_test_exe_is_unchanged() {
        let source = PathBuf::from("/internal-test-build/test-program");
        let executable = current_test_exe_cached(
            &OnceLock::new(),
            || Ok(source.clone()),
            |_| panic!("boot-volume executable must not be copied"),
        )
        .unwrap();
        assert_eq!(executable, source);
    }

    // The `/Volumes` staging refusal has no Windows counterpart.
    #[cfg(unix)]
    #[test]
    #[should_panic(expected = "refusing to execute a test daemon from a mounted volume")]
    fn staged_test_exe_must_not_remain_on_a_mounted_volume() {
        let _ = current_test_exe_cached(
            &OnceLock::new(),
            || Ok(PathBuf::from("/Volumes/synthetic-test-volume/test-program")),
            |_| PathBuf::from("/Volumes/synthetic-test-volume/ckdev-test-program"),
        );
    }

    #[test]
    fn test_exe_resolution_error_is_returned() {
        let error = current_test_exe_cached(
            &OnceLock::new(),
            || Err(std::io::Error::from(std::io::ErrorKind::NotFound)),
            |_| panic!("failed resolution must not stage a binary"),
        )
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    }
}

// These fixtures exercise the Unix pipe watcher, executable names and modes,
// and the `/Volumes` staging guard. Windows owns the daemon through a job.
#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn alive(pid: i32) -> bool {
        unsafe { libc::kill(pid, 0) == 0 }
    }

    async fn fixture() -> (super::super::ScratchDir, TestDaemon, i32) {
        let scratch = super::super::ScratchDir::new("daemon-lifetime");
        let pid_file = scratch.join("daemon.pid");
        let program = crate::write_fake_tool(
            scratch.path(),
            "ckdev-lifetime-fixture",
            b"#!/bin/sh\ntrap '' TERM\nexec sleep 600\n",
        )
        .unwrap();
        let daemon = TestDaemonCommand::new(&program, scratch.path())
            .env("PREFRONTAL_TEST_DAEMON_PID_FILE", &pid_file)
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        // The watcher (test-daemon-watch.py write_text) creates the pid file before it writes the pid, so wait for
        // a parseable pid rather than for the file to exist.
        let pid: i32 = loop {
            if let Some(pid) = std::fs::read_to_string(&pid_file)
                .ok()
                .and_then(|text| text.trim().parse().ok())
            {
                break pid;
            }
            assert!(Instant::now() < deadline, "fixture daemon did not start");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(alive(pid), "positive control: daemon is running");
        (scratch, daemon, pid)
    }

    async fn assert_gone(pid: i32) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while alive(pid) && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!alive(pid), "dropped harness leaked daemon pid {pid}");
    }

    #[tokio::test]
    async fn test_daemon_forwards_fixture_settings_but_not_subc_credentials() {
        let scratch = crate::ScratchDir::new("daemon-fixture-env");
        let output = scratch.join("stdout");
        let program = crate::write_fake_tool(
            scratch.path(),
            "ckdev-daemon-env",
            b"#!/bin/sh\nprintf '%s\\n' \"${SUBC_PORT-unset}\" \"${SUBC_TEST_OPERATOR_SCRIPT-unset}\" \"${SUBC_TEST_OPERATOR_EVENTS-unset}\" \"${SUBC_TEST_OPERATOR_APP_HARNESS-unset}\" \"${SUBC_MODULE_ID-unset}\" \"${SUBC_LAUNCH_NONCE-unset}\" \"${SUBC_LAUNCH_NONCE_FD-unset}\" \"${PREFRONTAL_TEST_DAEMON_ENV_SUBC_PORT-unset}\"\n",
        )
        .unwrap();
        let mut daemon = TestDaemonCommand::new(&program, scratch.path())
            .env("SUBC_PORT", "0")
            .env("SUBC_TEST_OPERATOR_SCRIPT", "fixture script")
            .env("SUBC_TEST_OPERATOR_EVENTS", "fixture events")
            .env("SUBC_TEST_OPERATOR_APP_HARNESS", "fixture-app")
            .env("SUBC_MODULE_ID", "not-daemon-identity")
            .env("SUBC_LAUNCH_NONCE", "not-a-credential")
            .env("SUBC_LAUNCH_NONCE_FD", "9")
            .stdout(Stdio::from(std::fs::File::create(&output).unwrap()))
            .spawn()
            .unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(5), daemon.wait())
            .await
            .unwrap()
            .unwrap()
            .success());
        assert_eq!(
            std::fs::read_to_string(output).unwrap(),
            "0\nfixture script\nfixture events\nfixture-app\nunset\nunset\nunset\nunset\n"
        );
    }

    #[tokio::test]
    async fn dropping_harness_mid_run_reaps_its_daemon() {
        let (_scratch, daemon, pid) = fixture().await;
        drop(daemon);
        assert_gone(pid).await;
    }

    #[tokio::test]
    async fn panic_unwinding_reaps_its_daemon() {
        let (_scratch, daemon, pid) = fixture().await;
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _daemon = daemon;
            panic!("intentional harness assertion");
        }));
        assert!(panic.is_err());
        assert_gone(pid).await;
    }

    #[tokio::test]
    async fn parent_pipe_eof_reaps_its_daemon_without_drop() {
        let (_scratch, mut daemon, pid) = fixture().await;
        daemon.tree.as_mut().unwrap().stdin().take();
        tokio::time::timeout(Duration::from_secs(5), daemon.wait())
            .await
            .unwrap()
            .unwrap();
        assert_gone(pid).await;
    }

    #[test]
    fn fleet_binary_is_published_as_ckdev_outside_the_build_directory() {
        let scratch = super::super::ScratchDir::new("fleet-name");
        let source = crate::write_fake_tool(
            scratch.path(),
            "ck-name-probe",
            b"#!/bin/sh\nprintf '%s\\n' \"$1\"\n",
        )
        .unwrap();
        let staged = stage_test_binary(&source);
        assert_eq!(staged.file_name().unwrap(), "ckdev-name-probe");
        let uid = unsafe { libc::getuid() };
        let expected = std::env::var_os("CORTEXKIT_CKDEV_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                // Without a lane override the shared staging helper uses the same
                // TMPDIR-or-/tmp base as Prefrontal's fixture executable staging.
                let base = super::super::executable_staging_root();
                base.parent()
                    .unwrap()
                    .join(format!("cortexkit-ckdev-{uid}"))
            });
        assert_eq!(staged.parent().unwrap().parent().unwrap(), expected);
        assert_eq!(
            std::fs::read(source).unwrap(),
            std::fs::read(&staged).unwrap()
        );
        let output = super::super::fenced_command(&staged, scratch.path())
            .arg("live")
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"live\n");
    }

    /// A daemon built under a production `ck-*` name, such as `ck-subc`, must
    /// actually start under the watcher, which refuses `ck-*` names. When
    /// staging kept the `ck-` name the watcher exited before starting the
    /// daemon, and the only symptom was a rig timing out on a connection file.
    #[tokio::test]
    async fn ck_named_daemon_starts_under_the_watcher() {
        let scratch = super::super::ScratchDir::new("ck-named-daemon");
        // Staging warm-execs the copy with `--version`, which must return.
        let source = crate::write_fake_tool(
            scratch.path(),
            "ck-started-probe",
            b"#!/bin/sh\n[ \"$1\" = --version ] && exit 0\n: > \"$1\"\nexec sleep 600\n",
        )
        .unwrap();
        let started = scratch.join("started");
        let stderr = std::fs::File::create(scratch.join("watcher.stderr")).unwrap();
        let _daemon = TestDaemonCommand::new(&source, scratch.path())
            .arg(&started)
            .stderr(stderr)
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !started.exists() {
            assert!(
                Instant::now() < deadline,
                "ck-* daemon never started; watcher stderr: {}",
                std::fs::read_to_string(scratch.join("watcher.stderr")).unwrap_or_default()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn mounted_volume_paths_are_recognized() {
        for path in [
            "/Volumes/ExampleDrive/targets/prefrontal/debug/ck-probe",
            "/volumes/EXAMPLEDRIVE/targets/prefrontal/debug/nats-server",
        ] {
            assert!(is_under_mounted_volume(Path::new(path)), "{path}");
        }
        for path in [
            "/tmp/cortexkit-ckdev-501/0123/ckdev-probe",
            "/VolumesCopy/targets/ck-probe",
            "/Users/example/Volumes/ck-probe",
            "nats-server",
            "python3",
        ] {
            assert!(!is_under_mounted_volume(Path::new(path)), "{path}");
        }
        let staged = stage_disclaimed_binary(&crate::current_test_exe().unwrap());
        assert!(!is_under_mounted_volume(&staged), "{}", staged.display());
    }

    #[test]
    fn test_daemon_refuses_a_program_on_a_mounted_volume() {
        let scratch = super::super::ScratchDir::new("volume-daemon");
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            TestDaemonCommand::new(
                Path::new("/Volumes/ExampleDrive/targets/prefrontal/debug/nats-server"),
                scratch.path(),
            )
        }));
        let message = refused.err().expect("a daemon on /Volumes must be refused");
        let message = message
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(message.contains("mounted volume"), "{message}");
    }
}
