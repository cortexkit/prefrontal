//! Independent stack capture for stalled dispatch and sustained process CPU use.
//! A future awaiting I/O owes no runtime turn until its waker fires.

use std::collections::VecDeque;
use std::future::Future;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::Child;
#[cfg(unix)]
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, Weak};
use std::task::{Context, Wake, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use prefrontal_base::data_home::{self, Rule};
use prefrontal_process::self_cpu_time as process_cpu_time;

const DIAGNOSTICS_DATA_HOME: Rule = Rule {
    utf8_only: false,
    allow_empty_home: true,
};
const TICK: Duration = Duration::from_secs(1);
const THRESHOLD_MS: u64 = 15_000;
const COOLDOWN_MS: u64 = 600_000;
const KEEP: usize = 5;
const CPU_WINDOW_MS: u64 = 10_000;
const CPU_KEEP: usize = 10;
const POLLING: u64 = 1;
const RUNNABLE: u64 = 2;
const DONE: u64 = 3;

#[derive(Clone)]
pub(super) struct DispatchMarkers(Arc<Registry>);

struct Registry {
    epoch: Instant,
    markers: Mutex<Vec<Weak<Marker>>>,
    latest_cpu_capture: Mutex<Option<CpuCapture>>,
}

#[derive(Clone, serde::Serialize)]
pub(super) struct CpuCapture {
    path: PathBuf,
    captured_at_ms: u64,
}

impl Default for DispatchMarkers {
    fn default() -> Self {
        Self(Arc::new(Registry {
            epoch: Instant::now(),
            markers: Mutex::new(Vec::new()),
            latest_cpu_capture: Mutex::new(None),
        }))
    }
}

impl DispatchMarkers {
    pub(super) fn augment_health(&self, report: &mut subc_client_rs::HealthReport) {
        let latest = self
            .0
            .latest_cpu_capture
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let metrics = report.metrics.get_or_insert_with(|| serde_json::json!({}));
        // Scope-sync poke counts by call site, reported beside the other
        // dispatch health so one snapshot carries both.
        metrics["scope_sync"] = serde_json::json!({
            "pokes_by_source":
                prefrontal_core_module::scope_owner::scope_sync_pokes_by_source(),
        });
        metrics["cpu_watchdog_latest_capture"] = serde_json::json!(latest);
    }

    fn record_cpu_capture(&self, path: PathBuf) {
        *self
            .0
            .latest_cpu_capture
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(CpuCapture {
            path,
            captured_at_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
        });
    }

    fn now_ms(&self) -> u64 {
        self.0.epoch.elapsed().as_millis() as u64
    }

    fn marker(&self) -> Arc<Marker> {
        let marker = Arc::new(Marker {
            registry: self.clone(),
            state: AtomicU64::new(encode(self.now_ms(), RUNNABLE)),
        });
        // Registration only appends. The once-a-second watchdog scan owns
        // pruning so dispatch never copies or walks the other live requests.
        self.0
            .markers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Arc::downgrade(&marker));
        marker
    }

    pub(super) fn track<F: Future>(&self, future: F) -> impl Future<Output = F::Output> {
        let marker = self.marker();
        let mut future = Box::pin(future);
        // Completion and cancellation both retire the marker, even if an I/O
        // driver retains a clone of the task's waker after the future is gone.
        let guard = MarkerGuard(Arc::clone(&marker));
        let mut cached: Option<(Arc<DispatchWake>, Waker)> = None;
        std::future::poll_fn(move |cx| {
            let _ = &guard;
            let polling = encode(marker.registry.now_ms(), POLLING);
            marker.state.store(polling, Ordering::Release);
            // Most polls keep the same executor waker. Reuse the adapter and
            // its Waker without an allocation or Arc clone on those polls.
            if cached
                .as_ref()
                .is_none_or(|(wake, _)| !wake.parent.will_wake(cx.waker()))
            {
                let wake = Arc::new(DispatchWake {
                    marker: Arc::clone(&marker),
                    parent: cx.waker().clone(),
                });
                let waker = Waker::from(Arc::clone(&wake));
                cached = Some((wake, waker));
            }
            let (_, waker) = cached.as_ref().expect("dispatch waker initialized");
            let result = future.as_mut().poll(&mut Context::from_waker(waker));
            if result.is_ready() {
                marker.state.store(DONE, Ordering::Release);
            } else {
                // A wake racing this poll changes POLLING to RUNNABLE. Do not
                // clear it: the next poll is still owed even after Pending.
                let _ =
                    marker
                        .state
                        .compare_exchange(polling, 0, Ordering::AcqRel, Ordering::Acquire);
            }
            result
        })
    }

    fn oldest_pending(&self) -> Option<u64> {
        let mut oldest = None;
        self.0
            .markers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .retain(|weak| {
                let Some(marker) = weak.upgrade() else {
                    return false;
                };
                let state = marker.state.load(Ordering::Acquire);
                if state & 3 == DONE {
                    return false;
                }
                if matches!(state & 3, POLLING | RUNNABLE) {
                    let since = (state >> 2) - 1;
                    oldest = Some(oldest.map_or(since, |old: u64| old.min(since)));
                }
                true
            });
        oldest
    }
}

fn encode(ms: u64, state: u64) -> u64 {
    ((ms + 1) << 2) | state
}

struct Marker {
    registry: DispatchMarkers,
    state: AtomicU64,
}

struct MarkerGuard(Arc<Marker>);
impl Drop for MarkerGuard {
    fn drop(&mut self) {
        self.0.state.store(DONE, Ordering::Release);
    }
}

struct DispatchWake {
    marker: Arc<Marker>,
    parent: Waker,
}

impl Wake for DispatchWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let now = self.marker.registry.now_ms();
        let _ = self
            .marker
            .state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                match state & 3 {
                    0 => Some(encode(now, RUNNABLE)),
                    POLLING => Some((state & !3) | RUNNABLE),
                    _ => None,
                }
            });
        self.parent.wake_by_ref();
    }
}

#[derive(Default)]
struct Detector {
    last_capture_ms: Option<u64>,
}

impl Detector {
    fn capture_due(&mut self, now_ms: u64, pending_since: Option<u64>) -> bool {
        let stalled =
            pending_since.is_some_and(|since| now_ms.saturating_sub(since) >= THRESHOLD_MS);
        let cooldown = self
            .last_capture_ms
            .is_some_and(|last| now_ms.saturating_sub(last) < COOLDOWN_MS);
        if !stalled || cooldown {
            return false;
        }
        // Failed attempts consume the cooldown too: a denied sampler must not
        // cause one child spawn and filesystem write every second indefinitely.
        self.last_capture_ms = Some(now_ms);
        true
    }
}

#[derive(Default)]
struct CpuDetector {
    observations: VecDeque<(u64, Duration)>,
    last_capture_ms: Option<u64>,
}

impl CpuDetector {
    fn capture_due(&mut self, now_ms: u64, cpu_time: Option<Duration>) -> bool {
        let Some(cpu_time) = cpu_time else {
            self.observations.clear();
            return false;
        };
        let Some((previous_ms, previous_cpu)) = self.observations.back().copied() else {
            self.observations.push_back((now_ms, cpu_time));
            return false;
        };
        let elapsed_ms = now_ms.saturating_sub(previous_ms);
        let cpu_delta = cpu_time.checked_sub(previous_cpu);
        // A missed observation or a counter reset cannot establish continuous
        // coverage of the ten-second window. Start with a fresh baseline.
        if elapsed_ms == 0 || elapsed_ms > 2_000 || cpu_delta.is_none() {
            self.observations.clear();
            self.observations.push_back((now_ms, cpu_time));
            return false;
        }
        self.observations.push_back((now_ms, cpu_time));
        let cutoff = now_ms.saturating_sub(CPU_WINDOW_MS);
        while self
            .observations
            .get(1)
            .is_some_and(|(time, _)| *time <= cutoff)
        {
            self.observations.pop_front();
        }
        let (start_ms, start_cpu) = self.observations[0];
        let (next_ms, next_cpu) = self.observations[1];
        // Ticks need not land exactly on the window boundary. Interpolate the
        // oldest interval so the average covers ten wall seconds, not ten ticks.
        let excluded_cpu = next_cpu.saturating_sub(start_cpu).as_secs_f64()
            * cutoff.saturating_sub(start_ms) as f64
            / (next_ms - start_ms) as f64;
        let window_cpu = cpu_time.saturating_sub(start_cpu).as_secs_f64() - excluded_cpu;
        let latest_hot = cpu_delta.unwrap().as_secs_f64() >= elapsed_ms as f64 / 1_000.0 * 0.8;
        if now_ms.saturating_sub(start_ms) < CPU_WINDOW_MS
            || window_cpu < CPU_WINDOW_MS as f64 / 1_000.0 * 0.8
            || !latest_hot
        {
            return false;
        }
        let cooldown = self
            .last_capture_ms
            .is_some_and(|last| now_ms.saturating_sub(last) < COOLDOWN_MS);
        if cooldown {
            return false;
        }
        // Failed attempts consume the cooldown, just as dispatch captures do.
        self.last_capture_ms = Some(now_ms);
        true
    }
}

#[derive(Clone, Copy)]
enum CaptureKind {
    Stall,
    Cpu,
}

impl CaptureKind {
    fn prefix(self) -> &'static str {
        match self {
            Self::Stall => "stall-",
            Self::Cpu => "cpu-",
        }
    }

    #[cfg(unix)]
    fn seconds(self) -> u32 {
        match self {
            Self::Stall => 3,
            Self::Cpu => 5,
        }
    }

    fn keep(self) -> usize {
        match self {
            Self::Stall => KEEP,
            Self::Cpu => CPU_KEEP,
        }
    }
}

/// Dropping the handle wakes the OS thread; shutdown never joins a sampler.
pub(super) struct StallWatchdog(mpsc::Sender<()>);

fn diagnostics_directory_under(data_home: Option<PathBuf>) -> io::Result<PathBuf> {
    Ok(data_home
        .ok_or_else(|| io::Error::other("HOME is unset"))?
        .join(prefrontal_core::DATA_DIRECTORY)
        .join("diagnostics"))
}

impl StallWatchdog {
    pub(super) fn spawn(markers: DispatchMarkers) -> io::Result<Self> {
        let directory = diagnostics_directory_under(data_home::resolve(DIAGNOSTICS_DATA_HOME))?;
        let (tx, rx) = mpsc::channel();
        std::thread::Builder::new()
            .name("core-stall-watchdog".into())
            .spawn(move || {
                let mut detector = Detector::default();
                let mut cpu_detector = CpuDetector::default();
                cpu_detector.capture_due(markers.now_ms(), process_cpu_time());
                let mut children: Vec<(Child, PathBuf, Instant)> = Vec::new();
                while matches!(rx.recv_timeout(TICK), Err(mpsc::RecvTimeoutError::Timeout)) {
                    children.retain_mut(|(child, path, started)| {
                        if started.elapsed() > Duration::from_secs(30) {
                            let _ = child.kill();
                        }
                        match child.try_wait() {
                            Ok(None) => true,
                            Ok(Some(status)) => {
                                if !status.success() {
                                    append_failure(path, &format!("sampler exited: {status}"));
                                }
                                false
                            }
                            Err(error) => {
                                append_failure(path, &format!("sampler wait failed: {error}"));
                                let _ = child.kill();
                                let _ = child.wait();
                                false
                            }
                        }
                    });
                    if detector.capture_due(markers.now_ms(), markers.oldest_pending()) {
                        // All file I/O and child creation stay on this OS thread,
                        // independent of Tokio and any locks held by dispatch.
                        if let Ok((Some(child), path)) =
                            start_capture(&directory, CaptureKind::Stall)
                        {
                            children.push((child, path, Instant::now()));
                        }
                    }
                    if cpu_detector.capture_due(markers.now_ms(), process_cpu_time()) {
                        if let Ok((child, path)) = start_capture(&directory, CaptureKind::Cpu) {
                            if let Some(child) = child {
                                markers.record_cpu_capture(path.clone());
                                children.push((child, path, Instant::now()));
                            }
                        }
                    }
                }
                for (mut child, _, _) in children {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            })?;
        Ok(Self(tx))
    }
}

impl Drop for StallWatchdog {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

fn append_failure(path: &Path, message: &str) {
    if let Ok(mut file) = std::fs::OpenOptions::new().append(true).open(path) {
        let _ = writeln!(file, "\nwatchdog: {message}");
    }
}

#[cfg(unix)]
fn capture_command(pid: u32, path: &Path, seconds: u32) -> prefrontal_process::Command {
    #[cfg(target_os = "macos")]
    let mut command = {
        let mut command = prefrontal_process::Command::new("/usr/bin/sample");
        command
            .args([
                pid.to_string(),
                seconds.to_string(),
                "-mayDie".into(),
                "-file".into(),
            ])
            .arg(path);
        command
    };
    #[cfg(not(target_os = "macos"))]
    let mut command = {
        let mut command = prefrontal_process::Command::new("/bin/sh");
        // A child observes kernel stacks for the capture duration even if the parent
        // runtime is wedged. Unreadable stacks retain thread state and wchan.
        command.arg("-c").arg(
            "i=0; while [ \"$i\" -lt \"$3\" ]; do for t in /proc/\"$1\"/task/*; do printf '\\ntask %s\\n' \"$t\"; cat \"$t/comm\" \"$t/status\" \"$t/wchan\" \"$t/stack\"; done; i=$((i+1)); sleep 1; done > \"$2\" 2>&1"
        ).arg("core-watchdog-sample").arg(pid.to_string()).arg(path).arg(seconds.to_string());
        command
    };
    sampler_environment(&mut command);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

#[cfg(unix)]
fn sampler_environment(command: &mut prefrontal_process::Command) {
    command.env_clear().env("PATH", "/usr/bin:/bin");
    for key in ck_prefrontal_harness::executor::DAEMON_CREDENTIAL_ENV {
        command.env_remove(key);
    }
}

fn start_capture(directory: &Path, kind: CaptureKind) -> io::Result<(Option<Child>, PathBuf)> {
    #[cfg(unix)]
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
    #[cfg(unix)]
    {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(directory)?;
        std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(windows)]
    prefrontal_base::private_state::create_private_dir(directory)?;
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let path = directory.join(format!(
        "{}{ms:020}-{}.txt",
        kind.prefix(),
        std::process::id()
    ));
    #[cfg(unix)]
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    #[cfg(windows)]
    let mut file = prefrontal_base::private_state::create_new_private_file(&path)?;
    let reason = match kind {
        CaptureKind::Stall => "dispatch owed a turn without progress for 15s",
        CaptureKind::Cpu => {
            "process CPU averaged at least 80% of one core over 10s and remains hot"
        }
    };
    #[cfg(unix)]
    writeln!(file, "watchdog: {reason}; sampling for {}s", kind.seconds())?;
    // Keep the stall record even on platforms without a stack sampler.
    #[cfg(windows)]
    writeln!(file, "watchdog: {reason}")?;
    prune_captures(directory, kind.prefix(), kind.keep())?;
    #[cfg(unix)]
    let child = Some(
        capture_command(std::process::id(), &path, kind.seconds())
            .spawn()
            .inspect_err(|error| {
                append_failure(&path, &format!("sampler spawn failed: {error}"));
            })?,
    );
    #[cfg(windows)]
    let child = None;
    Ok((child, path))
}

fn prune_captures(directory: &Path, prefix: &str, keep: usize) -> io::Result<()> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let valid = name
            .strip_prefix(prefix)
            .and_then(|rest| rest.strip_suffix(".txt"))
            .and_then(|rest| rest.split_once('-'))
            .is_some_and(|(ts, pid)| {
                ts.len() == 20
                    && ts.bytes().all(|b| b.is_ascii_digit())
                    && !pid.is_empty()
                    && pid.bytes().all(|b| b.is_ascii_digit())
            });
        if valid && entry.file_type()?.is_file() {
            files.push(entry.path());
        }
    }
    files.sort();
    let excess = files.len().saturating_sub(keep);
    for path in files.into_iter().take(excess) {
        std::fs::remove_file(&path)?;
        let report = path.with_extension("report.txt");
        match std::fs::remove_file(report) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;

    // Pins Unix XDG path resolution, including a non-UTF-8 HOME.
    #[cfg(unix)]
    #[test]
    fn diagnostics_directory_unix_goldens() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        type Golden<'a> = (
            &'a str,
            Option<&'a [u8]>,
            Option<&'a [u8]>,
            Option<&'a [u8]>,
        );
        let cases: [Golden<'_>; 6] = [
            (
                "nonempty XDG",
                Some(b"/data"),
                Some(b"/home/example"),
                Some(b"/data/cortexkit/prefrontal/diagnostics"),
            ),
            (
                "unset XDG",
                None,
                Some(b"/home/example"),
                Some(b"/home/example/.local/share/cortexkit/prefrontal/diagnostics"),
            ),
            (
                "empty XDG",
                Some(b""),
                Some(b"/home/example"),
                Some(b"/home/example/.local/share/cortexkit/prefrontal/diagnostics"),
            ),
            ("both unset", None, None, None),
            (
                "empty HOME",
                None,
                Some(b""),
                Some(b".local/share/cortexkit/prefrontal/diagnostics"),
            ),
            (
                "both non-UTF-8",
                Some(b"/data\xff"),
                Some(b"/home\xff"),
                Some(b"/data\xff/cortexkit/prefrontal/diagnostics"),
            ),
        ];
        for (case, xdg, home, expected) in cases {
            let actual = diagnostics_directory_under(data_home::resolve_unix(
                xdg.map(OsStr::from_bytes),
                home.map(OsStr::from_bytes),
                DIAGNOSTICS_DATA_HOME,
            ));
            if let Some(expected) = expected {
                assert_eq!(actual.unwrap().as_os_str().as_bytes(), expected, "{case}");
            } else {
                assert_eq!(actual.unwrap_err().to_string(), "HOME is unset", "{case}");
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn diagnostics_directory_uses_windows_sdk_data_home() {
        let sdk = PathBuf::from(cortexkit_store_types::resolve_data_home());
        assert_eq!(
            diagnostics_directory_under(data_home::resolve(DIAGNOSTICS_DATA_HOME)).unwrap(),
            sdk.join("cortexkit").join("prefrontal").join("diagnostics")
        );
    }

    #[cfg(windows)]
    #[test]
    fn watchdog_windows_records_stall_without_starting_sampler() {
        let dir = prefrontal_test_support::ScratchDir::new("stall-platform");
        let (child, path) = start_capture(dir.path(), CaptureKind::Stall).unwrap();
        assert!(child.is_none());
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            "watchdog: dispatch owed a turn without progress for 15s\n"
        );
    }

    #[test]
    fn cpu_watchdog_fires_after_ten_consecutive_seconds() {
        let mut detector = CpuDetector::default();
        assert!(!detector.capture_due(0, Some(Duration::ZERO)));
        for second in 1..10 {
            assert!(
                !detector.capture_due(second * 1_000, Some(Duration::from_millis(second * 900)))
            );
        }
        assert!(detector.capture_due(10_000, Some(Duration::from_millis(9_000))));
    }

    #[test]
    fn cpu_watchdog_short_burst_does_not_capture() {
        let mut detector = CpuDetector::default();
        detector.capture_due(0, Some(Duration::ZERO));
        // A burst can dominate the ten-second average, but sampling after it
        // ends would capture idle threads rather than the CPU culprit.
        for second in 1..=4 {
            assert!(!detector.capture_due(second * 1_000, Some(Duration::from_secs(second * 4))));
        }
        for second in 5..=20 {
            assert!(!detector.capture_due(second * 1_000, Some(Duration::from_secs(16))));
        }
    }

    #[test]
    fn cpu_watchdog_rate_limit_survives_recovery() {
        let mut detector = CpuDetector::default();
        let mut cpu_ms = 0;
        detector.capture_due(0, Some(Duration::ZERO));
        for second in 1..=610 {
            cpu_ms += if second == 11 { 0 } else { 900 };
            assert_eq!(
                detector.capture_due(second * 1_000, Some(Duration::from_millis(cpu_ms))),
                second == 10 || second == 610,
                "second {second}"
            );
        }
    }

    #[test]
    fn cpu_watchdog_fluctuating_load_above_average_threshold_captures() {
        let mut detector = CpuDetector::default();
        let mut cpu_ms = 0;
        detector.capture_due(0, Some(Duration::ZERO));
        for second in 1..=10 {
            cpu_ms += if second % 2 == 1 { 600 } else { 1_500 };
            assert_eq!(
                detector.capture_due(second * 1_000, Some(Duration::from_millis(cpu_ms))),
                second == 10,
                "second {second}"
            );
        }
    }

    #[test]
    fn cpu_watchdog_threshold_is_at_least_eighty_percent() {
        for (cpu_per_second_ms, expected) in [(800, true), (799, false)] {
            let mut detector = CpuDetector::default();
            detector.capture_due(0, Some(Duration::ZERO));
            for second in 1..10 {
                assert!(!detector.capture_due(
                    second * 1_000,
                    Some(Duration::from_millis(second * cpu_per_second_ms))
                ));
            }
            assert_eq!(
                detector.capture_due(10_000, Some(Duration::from_millis(10 * cpu_per_second_ms))),
                expected
            );
        }
    }

    #[test]
    fn cpu_watchdog_uses_elapsed_wall_time_for_rolling_average() {
        let mut detector = CpuDetector::default();
        detector.capture_due(0, Some(Duration::ZERO));
        for tick in 1..=10 {
            assert_eq!(
                detector.capture_due(tick * 1_050, Some(Duration::from_millis(tick * 900))),
                tick == 10
            );
        }
    }

    #[test]
    fn cpu_watchdog_gaps_failed_reads_and_counter_resets_restart_window() {
        for unavailable in [Some(Duration::ZERO), None] {
            let mut detector = CpuDetector::default();
            detector.capture_due(0, Some(Duration::ZERO));
            for second in 1..=4 {
                assert!(!detector
                    .capture_due(second * 1_000, Some(Duration::from_millis(second * 900))));
            }
            assert!(!detector.capture_due(5_000, unavailable));
            for second in 6..=14 {
                assert!(!detector
                    .capture_due(second * 1_000, Some(Duration::from_millis(second * 900))));
            }
        }
        let mut detector = CpuDetector::default();
        detector.capture_due(0, Some(Duration::ZERO));
        assert!(!detector.capture_due(10_000, Some(Duration::from_secs(20))));
        for second in 11..=20 {
            assert_eq!(
                detector.capture_due(
                    second * 1_000,
                    Some(Duration::from_millis(20_000 + (second - 10) * 900))
                ),
                second == 20
            );
        }
    }

    #[test]
    fn cpu_watchdog_retention_keeps_newest_ten_and_sibling_reports() {
        let dir = prefrontal_test_support::ScratchDir::new("cpu-retention");
        for n in 0..13 {
            let path = dir.path().join(format!("cpu-{n:020}-42.txt"));
            std::fs::write(&path, "sample").unwrap();
            std::fs::write(path.with_extension("report.txt"), "report").unwrap();
        }
        for name in [
            "cpu-not-a-capture.txt",
            "stall-00000000000000000000-42.txt",
            "write-ledger.jsonl",
        ] {
            std::fs::write(dir.path().join(name), "keep").unwrap();
        }
        prune_captures(dir.path(), "cpu-", CPU_KEEP).unwrap();
        for n in 0..13 {
            let path = dir.path().join(format!("cpu-{n:020}-42.txt"));
            assert_eq!(path.exists(), n >= 3);
            assert_eq!(path.with_extension("report.txt").exists(), n >= 3);
        }
        for name in [
            "cpu-not-a-capture.txt",
            "stall-00000000000000000000-42.txt",
            "write-ledger.jsonl",
        ] {
            assert!(dir.path().join(name).exists());
        }
    }

    #[test]
    fn cpu_watchdog_health_names_latest_capture_path_and_time() {
        let markers = DispatchMarkers::default();
        let mut report = subc_client_rs::HealthReport::ok();
        report.metrics = Some(serde_json::json!({"existing": true}));
        markers.augment_health(&mut report);
        assert!(report.metrics.as_ref().unwrap()["cpu_watchdog_latest_capture"].is_null());
        markers.record_cpu_capture(PathBuf::from(
            "/diagnostics/cpu-00000000000000000001-42.txt",
        ));
        markers.augment_health(&mut report);
        let metrics = report.metrics.unwrap();
        assert_eq!(metrics["existing"], true);
        assert_eq!(
            metrics["cpu_watchdog_latest_capture"]["path"],
            "/diagnostics/cpu-00000000000000000001-42.txt"
        );
        assert!(
            metrics["cpu_watchdog_latest_capture"]["captured_at_ms"]
                .as_u64()
                .unwrap()
                > 0
        );
    }

    #[test]
    fn watchdog_rate_limit_survives_recovery_and_repeated_stalls() {
        let mut detector = Detector::default();
        assert!(!detector.capture_due(14_999, Some(0)));
        assert!(detector.capture_due(15_000, Some(0)));
        assert!(!detector.capture_due(16_000, None));
        assert!(
            !detector.capture_due(40_000, Some(20_000)),
            "second stall is inside cooldown"
        );
        assert!(!detector.capture_due(614_999, Some(20_000)));
        assert!(detector.capture_due(615_000, Some(20_000)));
        assert!(!detector.capture_due(616_000, Some(20_000)));
    }

    #[test]
    fn watchdog_retention_keeps_newest_five_and_unrelated_files() {
        let dir = prefrontal_test_support::ScratchDir::new("stall-retention");
        for n in 0..8 {
            std::fs::write(dir.path().join(format!("stall-{n:020}-42.txt")), "sample").unwrap();
        }
        std::fs::write(dir.path().join("write-ledger.jsonl"), "ledger").unwrap();
        std::fs::write(dir.path().join("stall-not-a-capture.txt"), "keep").unwrap();
        prune_captures(dir.path(), "stall-", KEEP).unwrap();
        for n in 0..8 {
            assert_eq!(
                dir.path().join(format!("stall-{n:020}-42.txt")).exists(),
                n >= 3
            );
        }
        assert!(dir.path().join("write-ledger.jsonl").exists());
        assert!(dir.path().join("stall-not-a-capture.txt").exists());
    }

    struct NoopWake;
    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }

    #[test]
    fn watchdog_cached_waker_reuses_adapter_until_parent_changes() {
        struct CountWake(AtomicU64);
        impl Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let markers = DispatchMarkers::default();
        let saved = Arc::new(Mutex::new(Vec::new()));
        let inside = Arc::clone(&saved);
        let mut task = Box::pin(markers.track(std::future::poll_fn(move |cx| {
            inside.lock().unwrap().push(cx.waker().clone());
            Poll::<()>::Pending
        })));
        let first = Arc::new(CountWake(AtomicU64::new(0)));
        let first_waker = Waker::from(Arc::clone(&first));
        let mut cx = Context::from_waker(&first_waker);
        assert!(task.as_mut().poll(&mut cx).is_pending());
        assert!(task.as_mut().poll(&mut cx).is_pending());
        {
            let saved = saved.lock().unwrap();
            assert!(
                saved[0].will_wake(&saved[1]),
                "steady polls must reuse the adapter"
            );
        }

        let second = Arc::new(CountWake(AtomicU64::new(0)));
        let second_waker = Waker::from(Arc::clone(&second));
        let mut cx = Context::from_waker(&second_waker);
        assert!(task.as_mut().poll(&mut cx).is_pending());
        assert!(task.as_mut().poll(&mut cx).is_pending());
        let saved = saved.lock().unwrap();
        assert!(
            !saved[1].will_wake(&saved[2]),
            "a different parent needs a new adapter"
        );
        assert!(saved[2].will_wake(&saved[3]));
        saved[3].wake_by_ref();
        assert_eq!(first.0.load(Ordering::Relaxed), 0);
        assert_eq!(second.0.load(Ordering::Relaxed), 1);
        assert!(markers.oldest_pending().is_some());
    }

    #[test]
    fn watchdog_scan_prunes_retired_markers_and_preserves_idle_live_requests() {
        let markers = DispatchMarkers::default();
        let cancelled = markers.track(std::future::pending::<()>());
        let mut completed = Box::pin(markers.track(std::future::ready(())));
        let mut idle = Box::pin(markers.track(std::future::pending::<()>()));
        let runnable = markers.track(std::future::pending::<()>());
        let waker = Waker::from(Arc::new(NoopWake));
        let mut cx = Context::from_waker(&waker);
        assert!(completed.as_mut().poll(&mut cx).is_ready());
        assert!(idle.as_mut().poll(&mut cx).is_pending());
        drop(cancelled);
        assert_eq!(
            markers.0.markers.lock().unwrap().len(),
            4,
            "registration never scans or prunes"
        );
        assert!(markers.oldest_pending().is_some());
        assert_eq!(
            markers.0.markers.lock().unwrap().len(),
            2,
            "scan drops expired and DONE markers"
        );
        drop(runnable);
        assert!(markers.oldest_pending().is_none());
        assert_eq!(
            markers.0.markers.lock().unwrap().len(),
            1,
            "an idle I/O wait must remain registered"
        );
        drop(idle);
        assert!(markers.oldest_pending().is_none());
        assert!(markers.0.markers.lock().unwrap().is_empty());
    }

    #[test]
    fn watchdog_idle_await_is_not_pending_but_woken_dispatch_is() {
        let markers = DispatchMarkers::default();
        let saved = Arc::new(std::sync::Mutex::new(None));
        let inside = Arc::clone(&saved);
        let mut task = Box::pin(markers.track(std::future::poll_fn(move |cx| {
            *inside.lock().unwrap() = Some(cx.waker().clone());
            Poll::<()>::Pending
        })));
        let waker = Waker::from(Arc::new(NoopWake));
        let mut cx = Context::from_waker(&waker);
        assert!(markers.oldest_pending().is_some());
        assert!(task.as_mut().poll(&mut cx).is_pending());
        assert!(
            markers.oldest_pending().is_none(),
            "long I/O awaits owe no turn"
        );
        saved.lock().unwrap().as_ref().unwrap().wake_by_ref();
        assert!(markers.oldest_pending().is_some());
        drop(task);
        saved.lock().unwrap().as_ref().unwrap().wake_by_ref();
        assert!(
            markers.oldest_pending().is_none(),
            "cancelled tasks cannot rearm"
        );
    }

    #[test]
    fn watchdog_wake_during_poll_preserves_owed_turn() {
        let markers = DispatchMarkers::default();
        let mut task = Box::pin(markers.track(std::future::poll_fn(|cx| {
            cx.waker().wake_by_ref();
            Poll::<()>::Pending
        })));
        let waker = Waker::from(Arc::new(NoopWake));
        assert!(task
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        assert!(markers.oldest_pending().is_some());
    }

    // Only Unix has a stack sampler whose child environment can be inspected.
    #[cfg(unix)]
    #[test]
    fn watchdog_sampler_uses_disclaimed_command_and_scrubs_credentials() {
        struct RestoreEnv(Vec<(&'static str, Option<std::ffi::OsString>)>);
        impl Drop for RestoreEnv {
            fn drop(&mut self) {
                for (key, value) in &self.0 {
                    match value {
                        Some(value) => std::env::set_var(key, value),
                        None => std::env::remove_var(key),
                    }
                }
            }
        }
        let mut restore = RestoreEnv(Vec::new());
        for key in ck_prefrontal_harness::executor::DAEMON_CREDENTIAL_ENV {
            restore.0.push((key, std::env::var_os(key)));
            std::env::set_var(key, "watchdog-credential-must-not-leak");
        }
        let dir = prefrontal_test_support::ScratchDir::new("stall-child-env");
        let (child, _) = start_capture(dir.path(), CaptureKind::Stall).unwrap();
        let mut child = child.unwrap();
        // Inspect the actual production sampler, not a substitute env command
        // that could still pass if capture_command stopped applying the scrub.
        #[cfg(target_os = "linux")]
        let output = std::fs::read_to_string(format!("/proc/{}/environ", child.id())).unwrap();
        #[cfg(not(target_os = "linux"))]
        let output = {
            let mut ps = prefrontal_process::Command::new("/bin/ps");
            sampler_environment(&mut ps);
            let output = ps
                .args(["eww", "-p", &child.id().to_string(), "-o", "command="])
                .output()
                .unwrap();
            assert!(output.status.success());
            String::from_utf8(output.stdout).unwrap()
        };
        assert!(child.wait().unwrap().success());
        assert!(
            !output.contains("watchdog-credential-must-not-leak"),
            "{output}"
        );
        for key in ck_prefrontal_harness::executor::DAEMON_CREDENTIAL_ENV {
            assert!(!output.contains(key));
        }
    }

    #[test]
    fn watchdog_polling_dispatch_owes_progress_until_it_returns() {
        let markers = DispatchMarkers::default();
        let inside = markers.clone();
        let mut task = Box::pin(markers.track(std::future::poll_fn(move |_| {
            assert!(
                inside.oldest_pending().is_some(),
                "synchronous dispatch must be observable"
            );
            Poll::Ready(())
        })));
        let waker = Waker::from(Arc::new(NoopWake));
        assert!(task
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_ready());
        assert!(markers.oldest_pending().is_none());
    }

    // Unix provides stack data and mode bits; Windows retains only a diagnostic record.
    #[cfg(unix)]
    #[test]
    fn watchdog_platform_capture_finishes_with_private_evidence() {
        let dir = prefrontal_test_support::ScratchDir::new("stall-platform");
        for kind in [CaptureKind::Stall, CaptureKind::Cpu] {
            let (child, path) = start_capture(dir.path(), kind).unwrap();
            assert!(child.unwrap().wait().unwrap().success());
            assert!(path
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with(kind.prefix()));
            let text = std::fs::read_to_string(&path).unwrap();
            #[cfg(target_os = "linux")]
            assert!(
                text.contains("task /proc/") && text.contains("State:"),
                "{text}"
            );
            #[cfg(target_os = "linux")]
            assert_eq!(
                text.matches(&format!(
                    "task /proc/{}/task/{}\n",
                    std::process::id(),
                    std::process::id()
                ))
                .count(),
                kind.seconds() as usize
            );
            #[cfg(target_os = "macos")]
            assert!(text.contains("Call graph:"), "{text}");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(
                    std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
                    0o600
                );
            }
        }
    }
}
