//! Durable diagnostic copy of core's own log lines.
//!
//! Core's standard error stays connected to the supervisor, which captures every
//! byte written there. That includes what the Rust runtime writes just before an
//! abort ("has overflowed its stack", a fatal runtime error). A copy made by
//! a thread inside core cannot be relied on for those lines: the abort ends the
//! thread before it can copy them. So this file is fed from core's own code
//! instead: the tracing subscriber's lines (see `core_log`) and a panic hook.
//! Raw standard-error output from the runtime and from child processes is kept
//! only in the supervisor's capture.

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, TryLockError};
use std::time::{Duration, Instant};

const LOG_FILE_NAME: &str = "daemon.log";
const LOG_SIZE_LIMIT: u64 = 20 * 1024 * 1024;
const LOG_BACKUPS: usize = 5;
/// How long lines go only to standard error after a write failed. A full disk
/// often has room again soon, and opening the file for every line would be slow.
const REOPEN_PAUSE: Duration = Duration::from_secs(60);

/// The open log, once [`install`] has run in this process.
static LOG: OnceLock<Mutex<RollingFile>> = OnceLock::new();

/// Open the daemon log and copy every later panic message into it. Lines from
/// [`copy_line`] are appended from then on. Standard error itself is not touched.
pub fn install() -> io::Result<()> {
    let path = default_log_path()?;
    if let Some(parent) = path.parent() {
        crate::private_state::create_private_dir(parent)?;
    }
    let rolling = RollingFile::open(path, LOG_SIZE_LIMIT, LOG_BACKUPS)?;
    if LOG.set(Mutex::new(rolling)).is_err() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "the daemon log is already open in this process",
        ));
    }
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        // The default hook writes the message to standard error, which the
        // supervisor captures; do that first so the file copy cannot hold it up.
        previous(info);
        let thread = std::thread::current();
        let line = format!(
            "[{}] thread '{}' {}\n",
            prefrontal_core::MODULE_ID,
            thread.name().unwrap_or("<unnamed>"),
            info.to_string().replace('\n', " ")
        );
        copy_line_from_panic(line.as_bytes());
    }));
    Ok(())
}

/// Append one finished line, newline included, to the daemon log. Does nothing
/// before [`install`] has opened it.
pub fn copy_line(line: &[u8]) {
    let Some(log) = LOG.get() else {
        return;
    };
    let mut log = log.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    write_or_pause(&mut log, line);
}

/// A panic can happen while this thread already holds the log, inside a write.
/// Waiting for the lock there would deadlock, so a busy log skips the copy; the
/// message has already reached standard error.
fn copy_line_from_panic(line: &[u8]) {
    let Some(log) = LOG.get() else {
        return;
    };
    let mut log = match log.try_lock() {
        Ok(log) => log,
        Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        Err(TryLockError::WouldBlock) => return,
    };
    write_or_pause(&mut log, line);
}

fn write_or_pause(log: &mut RollingFile, line: &[u8]) {
    if log.file.is_none() && Instant::now() < log.reopen_at {
        return;
    }
    if let Err(error) = log.write_line(line) {
        log.file = None;
        log.reopen_at = Instant::now() + REOPEN_PAUSE;
        let _ = writeln!(
            io::stderr(),
            "[{}] daemon log write failed; lines go only to stderr for the next minute: {error}",
            prefrontal_core::MODULE_ID
        );
    }
}

fn default_log_path() -> io::Result<PathBuf> {
    log_path_under(crate::data_home::resolve(crate::data_home::DAEMON_LOG))
}

pub(crate) fn log_path_under(data_home: Option<PathBuf>) -> io::Result<PathBuf> {
    let data_home = data_home.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "HOME and XDG_DATA_HOME are both unavailable",
        )
    })?;
    Ok(data_home
        .join(prefrontal_core::DATA_DIRECTORY)
        .join(LOG_FILE_NAME))
}

struct RollingFile {
    path: PathBuf,
    /// `None` after a write failed, until a line arrives after `reopen_at`.
    file: Option<File>,
    reopen_at: Instant,
    /// Bytes in the file, or those written since a rotation failed, so that the
    /// next try waits for another `size_limit` bytes.
    size: u64,
    size_limit: u64,
    backups: usize,
    write_counter: prefrontal_core::write_ledger::Counter,
}

impl RollingFile {
    fn open(path: PathBuf, size_limit: u64, backups: usize) -> io::Result<Self> {
        let file = open_append_only(&path)?;
        let size = file.metadata()?.len();
        Ok(Self {
            path,
            file: Some(file),
            reopen_at: Instant::now(),
            size,
            size_limit: size_limit.max(1),
            backups,
            write_counter: prefrontal_core::write_ledger::register(
                prefrontal_core::write_ledger::Domain::Logs,
                "",
            ),
        })
    }

    fn write_line(&mut self, bytes: &[u8]) -> io::Result<()> {
        // The daemon stamps its own capture of stderr, but this file is read on
        // its own, so each line also starts with its UTC time.
        let stamp = chrono::Utc::now()
            .format("%Y-%m-%dT%H:%M:%S%.3fZ ")
            .to_string();
        let len = (stamp.len() + bytes.len()) as u64;
        if self.file.is_none() {
            let file = open_append_only(&self.path)?;
            self.size = file.metadata()?.len();
            self.file = Some(file);
        }
        if self.size > 0 && self.size.saturating_add(len) > self.size_limit {
            self.rotate()?;
        }
        let file = self.file.as_mut().expect("rolling log file is open");
        file.write_all(stamp.as_bytes())?;
        file.write_all(bytes)?;
        self.write_counter.credit(len, len);
        file.flush()?;
        self.size = self.size.saturating_add(len);
        Ok(())
    }

    fn rotate(&mut self) -> io::Result<()> {
        // Windows doesn't rename a file while it is open.
        if let Some(mut file) = self.file.take() {
            file.flush()?;
        }
        if let Err(error) = self.move_to_backups() {
            // On Windows, any program that has one of the files open can prevent
            // this. A log that grows past its limit is better than none.
            let _ = writeln!(
                io::stderr(),
                "[{}] daemon log rotation failed; the current file grows on: {error}",
                prefrontal_core::MODULE_ID
            );
        }
        self.file = Some(open_append_only(&self.path)?);
        self.size = 0;
        Ok(())
    }

    fn move_to_backups(&self) -> io::Result<()> {
        if self.backups == 0 {
            return remove_if_present(&self.path);
        }
        remove_if_present(&backup_path(&self.path, self.backups))?;
        for index in (1..self.backups).rev() {
            let source = backup_path(&self.path, index);
            if source.exists() {
                fs::rename(source, backup_path(&self.path, index + 1))?;
            }
        }
        if self.path.exists() {
            fs::rename(&self.path, backup_path(&self.path, 1))?;
        }
        Ok(())
    }
}

fn open_append_only(path: &Path) -> io::Result<File> {
    crate::private_state::open_private_append(path)
}

fn backup_path(path: &Path, index: usize) -> PathBuf {
    let mut name: OsString = path.as_os_str().to_owned();
    name.push(format!(".{index}"));
    PathBuf::from(name)
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_stamped(bytes: Vec<u8>, line: &[u8]) {
        let text = String::from_utf8(bytes).unwrap();
        let (stamp, rest) = text.split_once(' ').unwrap();
        assert!(
            chrono::DateTime::parse_from_rfc3339(stamp).is_ok(),
            "{stamp}"
        );
        assert!(stamp.ends_with('Z'), "{stamp}");
        assert_eq!(rest.as_bytes(), line);
    }

    #[test]
    fn daemon_log_rotation_restarts_active_file() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory =
            prefrontal_test_support::scratch_root().join(format!("prefrontal-daemon-log-{nonce}"));
        fs::create_dir_all(&directory).unwrap();
        let path = directory.join(LOG_FILE_NAME);
        let first = b"first line\n";
        let second = b"second line\n";
        let mut log = RollingFile::open(path.clone(), first.len() as u64 + 1, LOG_BACKUPS).unwrap();

        log.write_line(first).unwrap();
        log.write_line(second).unwrap();

        assert_stamped(fs::read(backup_path(&path, 1)).unwrap(), first);
        assert_stamped(fs::read(&path).unwrap(), second);
        assert!(!backup_path(&path, 2).exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_rotation_that_fails_keeps_the_log_and_is_tried_again_after_the_next_limit() {
        let directory = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let path = directory.path().join(LOG_FILE_NAME);
        // With its time, each of these lines has 32 bytes, so three of them fit.
        let mut log = RollingFile::open(path.clone(), 100, LOG_BACKUPS).unwrap();
        let mut write = |number: usize| {
            write_or_pause(&mut log, format!("line {number}\n").as_bytes());
            fs::read_to_string(&path).unwrap().lines().count()
        };
        // A folder can't be removed as a file, on any system.
        let oldest = backup_path(&path, LOG_BACKUPS);
        fs::create_dir(&oldest).unwrap();
        for number in 1..=4 {
            assert_eq!(write(number), number);
        }

        fs::remove_dir(&oldest).unwrap();
        assert_eq!(write(5), 5);
        assert_eq!(write(6), 6);
        assert_eq!(write(7), 1);
        let older = fs::read_to_string(backup_path(&path, 1)).unwrap();
        assert_eq!(older.lines().count(), 6, "{older}");
    }

    #[test]
    fn a_failed_write_opens_the_log_again_after_a_pause() {
        let directory = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let path = directory.path().join(LOG_FILE_NAME);
        let mut log = RollingFile::open(path.clone(), LOG_SIZE_LIMIT, LOG_BACKUPS).unwrap();
        log.file = Some(File::open(&path).unwrap());

        write_or_pause(&mut log, b"the handle can only read\n");
        write_or_pause(&mut log, b"during the pause\n");
        assert_eq!(fs::read(&path).unwrap(), b"");

        log.reopen_at = Instant::now();
        write_or_pause(&mut log, b"after the pause\n");
        assert_stamped(fs::read(&path).unwrap(), b"after the pause\n");
    }

    const ABORT_CHILD_HOME: &str = "PREFRONTAL_TEST_DAEMON_LOG_ABORT_CHILD_HOME";
    const ABORT_TEST: &str = "daemon_log::tests::an_aborting_process_keeps_its_last_stderr_line";
    const FATAL_LINE: &str = "fatal runtime error: daemon-log abort probe";

    /// The child half of the test below: open the log as core does at startup,
    /// copy one line, panic once on another thread, then write a fatal line
    /// straight to standard error and abort, as the runtime does on a stack
    /// overflow.
    fn abort_child() -> ! {
        install().expect("open the daemon log");
        copy_line(b"[prefrontal] WARN probe: copied line\n");
        let panicked = std::thread::Builder::new()
            .name("panic-probe".into())
            .spawn(|| panic!("daemon-log panic probe"))
            .unwrap()
            .join();
        assert!(panicked.is_err());
        let mut stderr = io::stderr().lock();
        let _ = stderr.write_all(format!("{FATAL_LINE}\n").as_bytes());
        std::process::abort();
    }

    /// Whatever a process writes to standard error just before it aborts must
    /// reach the stream its parent captures, and the daemon log still receives
    /// copied lines and panic messages. The test body runs in a child process,
    /// because the abort ends the process.
    #[test]
    fn an_aborting_process_keeps_its_last_stderr_line() {
        if std::env::var_os(ABORT_CHILD_HOME).is_some() {
            abort_child();
        }
        let home = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let child =
            std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", ABORT_TEST, "--nocapture", "--test-threads=1"])
                .env(ABORT_CHILD_HOME, "1")
                .env("XDG_DATA_HOME", home.path())
                .output()
                .unwrap();
        let stderr = String::from_utf8_lossy(&child.stderr);
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(child.status.signal(), Some(libc::SIGABRT), "{stderr}");
        }
        assert!(!child.status.success(), "{stderr}");
        assert!(
            stderr.lines().any(|line| line == FATAL_LINE),
            "the line written before the abort is missing from the captured stderr:\n{stderr}"
        );
        assert!(stderr.contains("daemon-log panic probe"), "{stderr}");
        let log =
            fs::read_to_string(log_path_under(Some(home.path().to_path_buf())).unwrap()).unwrap();
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "{log}");
        assert_stamped(
            format!("{}\n", lines[0]).into_bytes(),
            b"[prefrontal] WARN probe: copied line\n",
        );
        assert!(
            lines[1].contains("thread 'panic-probe' panicked at")
                && lines[1].contains("daemon-log panic probe"),
            "{log}"
        );
        assert!(!log.contains(FATAL_LINE), "{log}");
    }
}
