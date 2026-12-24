use super::platform::read_teardown_marker;
use super::worktree_bridge_pidfile_path;
#[cfg(unix)]
use prefrontal_process::Command;
use std::path::Path;
use std::sync::{Mutex, OnceLock};
#[cfg(unix)]
use std::time::{Duration, Instant};

pub(super) const WORKTREE_TEARDOWN_STALE_AFTER: std::time::Duration =
    std::time::Duration::from_secs(24 * 60 * 60);

/// The teardown marker created while Alfonso is about to inspect, WIP-commit, or remove a
/// worktree. It is a sibling of the pidfile and outside the git tree (`<path>.teardown`). Bridges
/// are expected to check this marker before attaching so they do not start writing into a directory
/// that the janitor has already begun tearing down.
pub fn worktree_bridge_teardown_path(worktree_path: &str) -> String {
    format!("{worktree_path}.teardown")
}

pub fn reclaim_liveness_inputs(worktree_path: &str) -> (Option<bool>, Option<bool>) {
    let in_process = teardowns_in_process()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains(worktree_path);
    (
        probe_worktree_bridge_alive(worktree_path).ok(),
        std::fs::read_to_string(worktree_bridge_teardown_path(worktree_path))
            .ok()
            .map(|body| teardown_marker_is_orphaned(&body, in_process)),
    )
}

#[derive(Debug)]
pub struct WorktreeTeardownGuard {
    marker_path: String,
}

static TEARDOWNS_IN_PROCESS: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();

pub(super) fn teardowns_in_process() -> &'static Mutex<std::collections::HashSet<String>> {
    TEARDOWNS_IN_PROCESS.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
}

impl Drop for WorktreeTeardownGuard {
    fn drop(&mut self) {
        // Remove the file and the in-process entry under one lock. Otherwise a claimer running
        // between the two steps could write a fresh marker and then lose its in-process entry
        // here, which would make its live marker look orphaned to the next claimer.
        // A poisoned set is still used: every holder changes it with a single insert or remove,
        // so a panic elsewhere cannot leave it half-updated, and panicking here while a guard is
        // dropped during unwinding would abort the whole process.
        let mut claims = teardowns_in_process()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _ = std::fs::remove_file(&self.marker_path);
        claims.remove(&self.marker_path);
    }
}

#[cfg(unix)]
const PROCESS_START_TIME_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(unix)]
const PROCESS_START_TIME_OUTPUT_CAP: usize = 4096;

// The C locale and UTC keep `ps` start times comparable between marker writers and readers.
#[cfg(unix)]
pub(super) fn teardown_owner_start_time(pid: i64) -> Option<String> {
    let program = if cfg!(target_os = "macos") {
        "/bin/ps"
    } else {
        "ps"
    };
    let mut command = Command::new(program);
    command
        .args(["-o", "lstart=", "-p", &pid.to_string()])
        .env("LC_ALL", "C")
        .env("TZ", "UTC");
    let crate::bounded_process::BoundedOutput::Exited {
        success: true,
        stdout,
        truncated: false,
    } = crate::bounded_process::run_bounded(
        command,
        Instant::now() + PROCESS_START_TIME_TIMEOUT,
        PROCESS_START_TIME_OUTPUT_CAP,
    )
    else {
        return None;
    };
    let start = String::from_utf8_lossy(&stdout)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    (!start.is_empty()).then_some(start)
}

#[cfg(windows)]
pub(super) fn teardown_owner_start_time(pid: i64) -> Option<String> {
    let start = prefrontal_process::windows_process_start_time(u32::try_from(pid).ok()?).ok()?;
    Some(format!("windows-v1-{start}"))
}

/// This process's start time, cached for teardown markers that must distinguish PID reuse.
pub(super) fn this_process_start_time() -> Option<&'static str> {
    static START: OnceLock<Option<String>> = OnceLock::new();
    START
        .get_or_init(|| teardown_owner_start_time(i64::from(std::process::id())))
        .as_deref()
}

// `None` denotes an out-of-range pid; the OS probe reports false only for a definitely dead pid.
pub(super) fn probe_pid_liveness(pid: i64) -> Option<bool> {
    #[cfg(unix)]
    libc::pid_t::try_from(pid).ok()?;
    Some(prefrontal_process::process_is_alive(
        u32::try_from(pid).ok()?,
    ))
}

/// Decide whether an existing teardown marker's owner is provably gone, so the marker can be
/// cleared before a day has passed. `in_process` says whether this process currently holds a
/// guard for the marker.
///
/// - No readable `pid=` line: never orphaned here; only the one-day age rule can clear it.
/// - The pid is this process: orphaned unless a guard is held, because an operation of this
///   process that ended without dropping its guard can never release the marker.
/// - The pid names no running process: orphaned.
/// - The pid is running and the marker records a `start=` time that differs from that
///   process's start time: the pid was reused by an unrelated process, so orphaned.
/// - Anything else (matching start time, a marker without `start=`, an inconclusive probe):
///   the claim is treated as held.
fn teardown_marker_is_orphaned(body: &str, in_process: bool) -> bool {
    let field = |key: &str| {
        body.lines()
            .find_map(|line| line.strip_prefix(key))
            .map(str::trim)
    };
    let Some(pid) = field("pid=")
        .and_then(|raw| raw.parse::<i64>().ok())
        .filter(|pid| *pid > 0)
    else {
        return false;
    };
    if pid == i64::from(std::process::id()) {
        return !in_process;
    }
    match probe_pid_liveness(pid) {
        Some(false) => true,
        None => false,
        Some(true) => match field("start=") {
            Some(recorded) => teardown_owner_start_time(pid).is_some_and(|current| {
                current != recorded.split_whitespace().collect::<Vec<_>>().join(" ")
            }),
            None => false,
        },
    }
}

/// Claim teardown for a present worktree. A marker whose recorded owner is provably gone (see
/// `teardown_marker_is_orphaned`) is cleared and the claim proceeds. Otherwise a marker blocks a
/// second remover until it is one day old, the backstop for markers without a readable owner;
/// a marker held by a guard in this process always blocks.
pub fn begin_worktree_teardown(
    worktree_path: &str,
) -> Result<Option<WorktreeTeardownGuard>, String> {
    match Path::new(worktree_path).try_exists() {
        Ok(false) => return Ok(None),
        Ok(true) => {}
        Err(e) => return Err(format!("cannot inspect worktree path: {e}")),
    }
    let marker_path = worktree_bridge_teardown_path(worktree_path);
    let marker = Path::new(&marker_path);
    // Everything that may run `ps` happens before the in-process claim set is taken: this
    // process's own start time (read once per process), and the verdict on an existing marker's
    // owner. The set is shared by every worktree's claim and guard release in this process, so
    // holding it while `ps` runs would stall all of them until it answered.
    let start_line = this_process_start_time()
        .map(|start| format!("start={start}\n"))
        .unwrap_or_default();
    let observed = read_teardown_marker(marker).map(|(identity, body)| {
        let orphaned = teardown_marker_is_orphaned(&body, false);
        (identity, body, orphaned)
    });
    // Hold the in-process claim set for the whole check-and-create so that, inside this
    // process, a marker naming this pid without a set entry really is orphaned rather than a
    // concurrent claim that has not been registered yet. A poisoned set is still used; see
    // the guard's Drop.
    let mut claims = teardowns_in_process()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match marker.try_exists() {
        Ok(true) => {
            if claims.contains(&marker_path) {
                return Err("worktree teardown is already claimed".to_string());
            }
            let stale = std::fs::metadata(marker)
                .and_then(|m| m.modified())
                .and_then(|modified| modified.elapsed().map_err(std::io::Error::other))
                .map(|age| age >= WORKTREE_TEARDOWN_STALE_AFTER)
                .map_err(|e| format!("cannot inspect existing teardown marker: {e}"))?;
            // The verdict reached before taking the set counts only if the marker is still the
            // same file with the same body; a marker replaced in between is treated as held. That
            // verdict assumed no guard in this process holds the marker, which the set has just
            // confirmed. An unreadable body is treated like one without a pid: only age can
            // clear it.
            let orphaned = !stale
                && match (read_teardown_marker(marker), &observed) {
                    (Some((identity, body)), Some((seen_identity, seen_body, verdict))) => {
                        identity == *seen_identity && body == *seen_body && *verdict
                    }
                    _ => false,
                };
            if !stale && !orphaned {
                return Err("worktree teardown is already claimed".to_string());
            }
            std::fs::remove_file(marker)
                .map_err(|e| format!("cannot clear stale teardown marker: {e}"))?;
        }
        Ok(false) => {}
        Err(e) => return Err(format!("cannot inspect teardown marker: {e}")),
    }

    let body = format!(
        "pid={}\n{start_line}worktree={}\n",
        std::process::id(),
        worktree_path
    );
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(marker)
        .map_err(|e| format!("cannot claim teardown marker: {e}"))?;
    use std::io::Write;
    if let Err(e) = file.write_all(body.as_bytes()) {
        let _ = std::fs::remove_file(marker);
        return Err(format!("cannot write teardown marker: {e}"));
    }
    claims.insert(marker_path.clone());
    drop(claims);

    #[cfg(any(test, feature = "test-support"))]
    run_teardown_marker_hook_for_test(worktree_path);

    Ok(Some(WorktreeTeardownGuard { marker_path }))
}

/// How often a teardown claim refusal that keeps repeating unchanged for the same worktree is
/// logged again. Removal retries every second while a marker is held, so without this a single
/// stuck marker writes thousands of identical lines an hour.
pub(super) const TEARDOWN_REFUSAL_RELOG_AFTER_MS: i64 = 60 * 60 * 1000;

#[derive(Debug)]
struct TeardownRefusalLogEntry {
    reason: String,
    last_logged_ms: i64,
    suppressed: u64,
}
prefrontal_core::held_bytes!(TeardownRefusalLogEntry { reason });

/// Per-worktree memory of the last logged teardown claim refusal. A refusal is logged the first
/// time, again when its reason changes, and otherwise at most once per
/// `TEARDOWN_REFUSAL_RELOG_AFTER_MS`, carrying the number of identical refusals left unlogged.
#[derive(Debug, Default)]
pub struct TeardownRefusalLogThrottle {
    entries: std::collections::HashMap<String, TeardownRefusalLogEntry>,
}
prefrontal_core::held_bytes!(entries(entries) TeardownRefusalLogThrottle { entries });

impl TeardownRefusalLogThrottle {
    /// Record one refusal. Returns `None` when it should stay silent, or `Some(suppressed)` when
    /// it should be logged, where `suppressed` counts the identical refusals for this worktree
    /// that were not logged since the previous line.
    pub fn record(&mut self, worktree_path: &str, reason: &str, now_ms: i64) -> Option<u64> {
        match self.entries.get_mut(worktree_path) {
            Some(entry)
                if entry.reason == reason
                    && now_ms.saturating_sub(entry.last_logged_ms)
                        < TEARDOWN_REFUSAL_RELOG_AFTER_MS =>
            {
                entry.suppressed += 1;
                None
            }
            Some(entry) => {
                let suppressed = entry.suppressed;
                entry.reason = reason.to_string();
                entry.last_logged_ms = now_ms;
                entry.suppressed = 0;
                Some(suppressed)
            }
            None => {
                self.entries.insert(
                    worktree_path.to_string(),
                    TeardownRefusalLogEntry {
                        reason: reason.to_string(),
                        last_logged_ms: now_ms,
                        suppressed: 0,
                    },
                );
                Some(0)
            }
        }
    }

    /// Forget a worktree once a claim succeeds or the worktree is gone, so a later refusal is
    /// logged afresh and the map does not grow without bound.
    pub fn clear(&mut self, worktree_path: &str) {
        self.entries.remove(worktree_path);
    }
}

/// The process-wide throttle used by the removal retry loop.
pub fn teardown_refusal_log_throttle() -> &'static Mutex<TeardownRefusalLogThrottle> {
    static THROTTLE: OnceLock<Mutex<TeardownRefusalLogThrottle>> = OnceLock::new();
    prefrontal_core::held_memory::once("worktree.teardown_refusal_log", &THROTTLE)
}

#[cfg(any(test, feature = "test-support"))]
static TEARDOWN_MARKER_HOOK: Mutex<Option<(String, fn(&str))>> = Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
pub fn set_teardown_marker_hook_for_test(target_path: Option<String>, hook: Option<fn(&str)>) {
    let mut slot = TEARDOWN_MARKER_HOOK
        .lock()
        .expect("teardown marker hook poisoned");
    *slot = match (target_path, hook) {
        (Some(path), Some(hook)) => Some((path, hook)),
        _ => None,
    };
}

#[cfg(any(test, feature = "test-support"))]
fn run_teardown_marker_hook_for_test(worktree_path: &str) {
    let hook = {
        let slot = TEARDOWN_MARKER_HOOK
            .lock()
            .expect("teardown marker hook poisoned");
        slot.as_ref()
            .filter(|(target, _)| target == worktree_path)
            .map(|(_, hook)| *hook)
    };
    if let Some(hook) = hook {
        hook(worktree_path);
    }
}

/// Probe bridge liveness with an explicit error channel. A missing pidfile or an OS result proving
/// that the recorded process no longer exists returns successful `false`; unreadable, malformed,
/// permission-denied, and unknown-platform results are inconclusive and must fail closed in the
/// janitor.
pub fn probe_worktree_bridge_alive(worktree_path: &str) -> Result<bool, String> {
    let pidfile = worktree_bridge_pidfile_path(worktree_path);
    let raw = match std::fs::read_to_string(&pidfile) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(format!("cannot read bridge pidfile {pidfile}: {e}")),
    };
    let pid: i64 = raw
        .trim()
        .parse()
        .map_err(|e| format!("bridge pidfile contains an invalid pid: {e}"))?;
    if pid <= 0 {
        return Err("bridge pidfile contains a non-positive pid".to_string());
    }
    // The pidfile has no start time, so a live process that reused its pid still counts as alive.
    probe_pid_liveness(pid).ok_or_else(|| format!("bridge pid {pid} liveness is inconclusive"))
}

/// True when a task-bridge still has LIVE handles for this worktree. This compatibility wrapper
/// retains the historical boolean API; the disk-truth janitor uses the fallible probe above.
pub fn is_worktree_bridge_alive(worktree_path: &str) -> bool {
    probe_worktree_bridge_alive(worktree_path).unwrap_or(true)
}
