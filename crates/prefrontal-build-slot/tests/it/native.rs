use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const ROLE: &str = "PREFRONTAL_BUILD_SLOT_TEST_ROLE";
const ROOT: &str = "PREFRONTAL_BUILD_SLOT_TEST_ROOT";
const LIMIT: Duration = Duration::from_secs(10);

#[cfg(windows)]
mod windows;

fn fixture_command(wrapper: Option<&Path>, role: &str) -> Command {
    let test_binary = std::env::current_exe().unwrap();
    let mut command = if let Some(wrapper) = wrapper {
        let mut command = Command::new(wrapper);
        command.arg(test_binary);
        command
    } else {
        Command::new(test_binary)
    };
    command
        .args([
            "--exact",
            "native::compiler_fixture",
            "--ignored",
            "--nocapture",
        ])
        // The wrapper detects a compile; libtest treats the argument as an
        // additional filter (not an option), alongside the exact test name.
        .args(["--", "--emit=link"])
        .env(ROLE, role);
    command
}

#[test]
#[ignore = "launched by the wrapper as the compile child"]
fn compiler_fixture() {
    match std::env::var(ROLE).as_deref() {
        Ok("exit") => std::process::exit(37),
        // Unix alone reports signal death separately from an ordinary exit code.
        #[cfg(unix)]
        Ok("signal") => {
            extern "C" {
                fn raise(signal: i32) -> i32;
            }
            // SAFETY: SIGTERM (15 on Linux and macOS) targets only this fixture.
            unsafe { raise(15) };
            panic!("fixture survived SIGTERM");
        }
        #[cfg(windows)]
        Ok(role) => windows::run_fixture(role),
        _ => panic!("missing compiler fixture role"),
    }
}

struct Pool(PathBuf);

impl Pool {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let parent = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let root = parent.join(format!(
            "build-slot-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        // CARGO_TARGET_TMPDIR is fixed at compile time; a test run from a
        // nextest archive on another machine may not have that folder yet.
        fs::create_dir_all(&root).unwrap();
        let pool = Self(root);
        let wrapper = pool.wrapper();
        fs::copy(env!("CARGO_BIN_EXE_prefrontal-build-slot"), &wrapper).unwrap();
        fs::write(wrapper.with_extension("root"), pool.0.to_str().unwrap()).unwrap();
        fs::write(wrapper.with_extension("cache"), "").unwrap();
        fs::write(pool.0.join("limit"), "1").unwrap();
        pool
    }

    fn wrapper(&self) -> PathBuf {
        self.0.join(format!(
            "prefrontal-build-slot{}",
            std::env::consts::EXE_SUFFIX
        ))
    }

    fn command(&self, role: &str) -> Command {
        let mut command = fixture_command(Some(&self.wrapper()), role);
        command.env(ROOT, &self.0).stdout(Stdio::null());
        command
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn wait_for<T>(what: &str, mut poll: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(value) = poll() {
            return value;
        }
        assert!(start.elapsed() < LIMIT, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

struct WrappedChild(Child);

impl WrappedChild {
    fn spawn(command: &mut Command) -> Self {
        Self(command.spawn().unwrap())
    }

    fn wait(&mut self) -> ExitStatus {
        wait_for("wrapper exit", || self.0.try_wait().unwrap())
    }
}

impl Drop for WrappedChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn compile_exit_code_is_preserved() {
    let pool = Pool::new();
    let status = WrappedChild::spawn(&mut pool.command("exit")).wait();
    assert_eq!(status.code(), Some(37));
}

// A numeric exit code of 128 + SIGTERM is not a signal death on Unix.
#[cfg(unix)]
#[test]
fn compile_termination_signal_is_reraised() {
    use std::os::unix::process::ExitStatusExt;

    let pool = Pool::new();
    let status = WrappedChild::spawn(&mut pool.command("signal")).wait();
    assert_eq!(status.signal(), Some(15));
}
