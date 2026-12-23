//! External builds are not represented by a task's terminal state or its operation guard.
//! Defer destructive cleanup while the checkout is occupied or its build output is recent.

use super::cache_timer::CachePurgeRetry;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::UNIX_EPOCH;

const RECENT_BUILD_MS: i64 = 15 * 60_000;

#[cfg(test)]
type SeedCwdFixture = (PathBuf, Result<Option<u32>, &'static str>);

#[cfg(test)]
thread_local! {
    static SEED_CWD_FIXTURE: std::cell::RefCell<Option<SeedCwdFixture>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn with_seed_cwd_probe<T>(
    profile: &Path,
    result: Result<Option<u32>, &'static str>,
    run: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<SeedCwdFixture>);
    impl Drop for Restore {
        fn drop(&mut self) {
            SEED_CWD_FIXTURE.with(|fixture| fixture.replace(self.0.take()));
        }
    }

    let _restore = Restore(
        SEED_CWD_FIXTURE.with(|fixture| fixture.replace(Some((profile.to_path_buf(), result)))),
    );
    run()
}

fn seed_cwd_probe(profile: &Path) -> Result<Option<u32>, String> {
    #[cfg(test)]
    if let Some(result) = SEED_CWD_FIXTURE.with(|fixture| {
        fixture
            .borrow()
            .as_ref()
            .filter(|(path, _)| path == profile)
            .map(|(_, result)| *result)
    }) {
        return result.map_err(str::to_owned);
    }
    crate::worker_liveness::stall_watchdog::live_cargo_in_checkout(profile)
}

/// Snapshot retained Cargo artifacts so a clone cannot mix different builds.
/// Inspect each entry rather than just directory mtimes: overwriting an existing
/// rlib does not change its directory's mtime. One deadline covers this scan
/// and the caller's subsequent clone.
pub fn seed_snapshot(
    target: &Path,
    deadline: std::time::Instant,
) -> Result<std::collections::BTreeMap<PathBuf, (u64, std::time::SystemTime, bool)>, String> {
    match seed_cwd_probe(target) {
        Ok(Some(pid)) => {
            return Err(format!(
                "live cargo/compiler pid={pid} has cwd under {}",
                target.display()
            ))
        }
        Ok(None) => {}
        Err(error) => return Err(format!("process cwd probe unavailable: {error}")),
    }
    let now = std::time::SystemTime::now();
    let mut snapshot = std::collections::BTreeMap::new();
    let mut pending = vec![target.to_path_buf()];
    while let Some(path) = pending.pop() {
        if std::time::Instant::now() >= deadline {
            return Err("build activity scan exceeded seed deadline".into());
        }
        // These entries are pruned from the clone, so their session activity
        // cannot tear any retained artifact and need not delay a launch.
        if path.file_name().is_some_and(|name| {
            matches!(name.to_str(), Some("incremental" | "rust-test-gate"))
                || name.to_string_lossy().contains(".codesign-stamp")
        }) {
            continue;
        }
        let metadata = std::fs::symlink_metadata(&path)
            .map_err(|error| format!("cannot read build activity {}: {error}", path.display()))?;
        let modified = metadata.modified().map_err(|error| error.to_string())?;
        if now.duration_since(modified).unwrap_or_default().as_millis() < RECENT_BUILD_MS as u128 {
            return Err(format!(
                "recent write under {} (within the last 15 minutes)",
                path.display()
            ));
        }
        snapshot.insert(path.clone(), (metadata.len(), modified, metadata.is_file()));
        if metadata.is_dir() {
            for entry in std::fs::read_dir(&path).map_err(|error| error.to_string())? {
                let entry = entry.map_err(|error| error.to_string())?;
                if path != target
                    || matches!(
                        entry.file_name().to_str(),
                        Some(
                            "deps"
                                | "build"
                                | ".fingerprint"
                                | ".cargo-lock"
                                | ".cargo-build-lock"
                                | ".cargo-artifact-lock"
                        )
                    )
                {
                    pending.push(entry.path());
                }
            }
        }
    }
    Ok(snapshot)
}

fn logged_skips() -> &'static Mutex<HashSet<PathBuf>> {
    static LOGGED: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    LOGGED.get_or_init(Default::default)
}

fn activity_key(worktree: &Path) -> PathBuf {
    worktree
        .canonicalize()
        .unwrap_or_else(|_| worktree.to_path_buf())
}

#[cfg(any(test, feature = "test-support"))]
pub fn skip_logged_for_test(worktree: &Path) -> bool {
    logged_skips()
        .lock()
        .unwrap()
        .contains(&activity_key(worktree))
}

#[cfg(any(test, feature = "test-support"))]
fn activity_skip_waiters(
) -> &'static Mutex<std::collections::HashMap<PathBuf, Vec<tokio::sync::oneshot::Sender<()>>>> {
    static WAITERS: OnceLock<
        Mutex<std::collections::HashMap<PathBuf, Vec<tokio::sync::oneshot::Sender<()>>>>,
    > = OnceLock::new();
    WAITERS.get_or_init(Default::default)
}

#[cfg(any(test, feature = "test-support"))]
/// Wait for this checkout's activity guard to log a skip without polling the log.
pub fn activity_skip_signal_for_test(worktree: &Path) -> tokio::sync::oneshot::Receiver<()> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    activity_skip_waiters()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(activity_key(worktree))
        .or_default()
        .push(sender);
    receiver
}

pub fn live_process_in_worktree(worktree: &Path) -> Result<Option<u32>, String> {
    cwd_probe(worktree)
}

/// Every process's working directory, sampled at most once and shared by every checkout one
/// cleanup pass visits. Listing the process table costs a `ps` and one kernel query per process,
/// so a pass over many checkouts reads it once rather than once per checkout. The sample is
/// taken on first use, so a pass that never reaches the in-use check never lists processes.
#[derive(Default)]
pub struct ProcessSnapshot {
    cwds: OnceLock<Result<Vec<(u32, PathBuf)>, String>>,
}

impl ProcessSnapshot {
    pub fn new() -> Self {
        Self::default()
    }

    /// The lowest pid whose working directory is inside `worktree`, if any.
    fn live_process_in(&self, worktree: &Path) -> Result<Option<u32>, String> {
        // Test processes (see `test_mode`) never read the real process table; they
        // answer from the per-path simulations instead.
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            return simulated_cwd_probe(worktree);
        }
        let cwds = self
            .cwds
            .get_or_init(crate::worker_liveness::stall_watchdog::process_cwd_snapshot)
            .as_ref()
            .map_err(Clone::clone)?;
        let root = worktree
            .canonicalize()
            .unwrap_or_else(|_| worktree.to_path_buf());
        Ok(cwds
            .iter()
            .filter(|(_, cwd)| prefrontal_process::path_starts_with(cwd, &root))
            .map(|(pid, _)| *pid)
            .min())
    }
}

pub(super) fn in_use_reason(worktree: &Path, now: i64) -> Option<String> {
    in_use_reason_given(worktree, now, live_process_in_worktree(worktree))
}

fn in_use_reason_given(
    worktree: &Path,
    now: i64,
    live: Result<Option<u32>, String>,
) -> Option<String> {
    process_activity(live).map(|hold| hold.reason).or_else(|| {
        build_activity(worktree, now, || {
            let mut targets = known_cargo_targets(worktree);
            targets.extend(
                crate::worktree::cargo_target_directories_at(&worktree.to_string_lossy())
                    .into_iter()
                    .map(|(name, _)| name),
            );
            targets
        })
        .map(|hold| hold.reason)
    })
}

fn process_activity(live: Result<Option<u32>, String>) -> Option<CacheHold> {
    match live {
        Ok(Some(pid)) => Some(CacheHold::new(
            "live_process",
            format!("live process pid={pid} has cwd inside the worktree"),
        )),
        Ok(None) => None,
        Err(error) => Some(CacheHold::new(
            "process_probe_unavailable",
            format!("process cwd probe unavailable: {error}"),
        )),
    }
}

fn cwd_probe(worktree: &Path) -> Result<Option<u32>, String> {
    #[cfg(test)]
    CWD_PROBES.with(|count| count.set(count.get() + 1));
    #[cfg(any(test, feature = "test-support"))]
    if crate::test_mode::active() {
        return simulated_cwd_probe(worktree);
    }
    crate::worker_liveness::stall_watchdog::live_process_in_worktree(worktree)
}

#[cfg(test)]
thread_local! {
    static CWD_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn cwd_probe_count_for_test() -> usize {
    CWD_PROBES.with(std::cell::Cell::get)
}

struct CacheHold {
    kind: &'static str,
    reason: String,
    retry: CachePurgeRetry,
}

impl CacheHold {
    fn new(kind: &'static str, reason: String) -> Self {
        Self {
            kind,
            reason,
            retry: CachePurgeRetry::Backoff,
        }
    }

    fn recent(relative: &str, written_ms: i64) -> Self {
        Self {
            kind: "recent_build",
            reason: format!("recent write under {relative} (within the last 15 minutes)"),
            retry: CachePurgeRetry::At(written_ms.saturating_add(RECENT_BUILD_MS)),
        }
    }

    fn record(self, task: &str, worktree: &Path) -> CachePurgeRetry {
        super::cache_diagnostics::record(task, worktree, "activity", self.kind, &self.reason);
        log_activity_skip(worktree, &self.reason);
        self.retry
    }
}

fn build_activity(
    worktree: &Path,
    now: i64,
    targets: impl FnOnce() -> Vec<String>,
) -> Option<CacheHold> {
    #[cfg(any(test, feature = "test-support"))]
    if crate::test_mode::active() {
        match simulation_for(worktree).map(|simulation| simulation.recency) {
            None | Some(TestBuildRecency::FromDisk) => {}
            Some(TestBuildRecency::LastWriteAt(written_ms))
                if now.saturating_sub(written_ms) < RECENT_BUILD_MS =>
            {
                return Some(CacheHold::recent("target", written_ms));
            }
            Some(TestBuildRecency::LastWriteAt(_) | TestBuildRecency::NoBuildOutput) => {
                return None
            }
        }
    }
    disk_build_activity(worktree, now, targets())
}

fn known_cargo_targets(worktree: &Path) -> Vec<String> {
    let mut targets = vec!["target".to_string()];
    targets.extend(crate::worktree::configured_local_build_directory(worktree));
    targets.extend(crate::worktree::configured_local_cargo_env_directory(
        worktree,
    ));
    targets
}

fn disk_build_activity(worktree: &Path, now: i64, targets: Vec<String>) -> Option<CacheHold> {
    // Directory mtimes are a cheap activity proxy, not a recursive search. Checking debug
    // separately catches a new build entry even when target itself has not changed.
    let mut newest = None;
    for relative in targets
        .iter()
        .flat_map(|name| [name.clone(), format!("{name}/debug")])
    {
        let path = worktree.join(&relative);
        let modified = match std::fs::metadata(&path).and_then(|metadata| metadata.modified()) {
            Ok(modified) => modified,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Some(CacheHold::new(
                    "activity_metadata_unavailable",
                    format!("cannot read {relative} activity: {error}"),
                ))
            }
        };
        let modified_ms = modified
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64;
        if now.saturating_sub(modified_ms) < RECENT_BUILD_MS
            && newest.as_ref().is_none_or(|(time, _)| modified_ms > *time)
        {
            newest = Some((modified_ms, relative));
        }
    }
    newest.map(|(written_ms, relative)| CacheHold::recent(&relative, written_ms))
}

/// A recent write at a known Cargo target can defer discovery and process sampling alike.
#[doc(hidden)]
pub fn cache_activity_before_discovery(
    task: &str,
    worktree: &Path,
    now: i64,
    processes: &ProcessSnapshot,
) -> Option<CachePurgeRetry> {
    build_activity(worktree, now, || known_cargo_targets(worktree))
        .or_else(|| process_activity(processes.live_process_in(worktree)))
        .map(|hold| hold.record(task, worktree))
}

/// Package-local Cargo targets can only be checked after discovery. Reuse its results.
#[doc(hidden)]
pub fn cache_activity_after_discovery(
    task: &str,
    worktree: &Path,
    now: i64,
    cache_directories: &[(String, PathBuf)],
) -> Option<CachePurgeRetry> {
    build_activity(worktree, now, || {
        crate::worktree::cargo_target_directories_among(worktree, cache_directories.iter().cloned())
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    })
    .map(|hold| hold.record(task, worktree))
}

/// Skips are not a disposition: callers leave the checkout eligible for the next pass.
/// Log at most once per checkout per process, even if the PID or activity reason changes.
pub fn skip_if_in_use(worktree: &Path, now: i64) -> bool {
    let Some(reason) = in_use_reason(worktree, now) else {
        return false;
    };
    log_activity_skip(worktree, &reason);
    true
}

pub fn skip_removal_if_in_use(
    worktree: &Path,
    now: i64,
    retry_refusal: Option<&Mutex<String>>,
) -> bool {
    skip_removal_given(worktree, now, cwd_probe(worktree), retry_refusal)
}

fn skip_removal_given(
    worktree: &Path,
    now: i64,
    live: Result<Option<u32>, String>,
    retry_refusal: Option<&Mutex<String>>,
) -> bool {
    let Some(reason) = in_use_reason_given(worktree, now, live) else {
        return false;
    };
    if let Some(refusal) = retry_refusal {
        *refusal.lock().unwrap() = reason.clone();
    }
    log_activity_skip(worktree, &reason);
    true
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use crate::worker_liveness::stall_watchdog::{
        self, InFlightTool, ProcessProbe, StallProbe, SystemStallProbe,
    };
    use std::process::Command;
    use std::time::{Duration, Instant};

    #[test]
    fn windows_finds_a_program_in_a_checkout_without_calling_ps() {
        const CHILD: &str = "PREFRONTAL_TEST_NO_PS_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let scratch = prefrontal_test_support::ScratchDir::new("no-ps");
            prefrontal_test_support::write_fake_tool(
                scratch.path(),
                "ps",
                "#!/bin/sh\nprintf called > ps-called\n",
            )
            .unwrap();
            let path = std::env::var_os("PATH").unwrap_or_default();
            let path = std::env::join_paths(
                std::iter::once(scratch.path().to_path_buf()).chain(std::env::split_paths(&path)),
            )
            .unwrap();
            let output = Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", "worktree_runtime::activity::tests::windows_finds_a_program_in_a_checkout_without_calling_ps"])
                .env(CHILD, "1")
                .env("PATH", path)
                .current_dir(scratch.path())
                .output().unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed; 0 failed"),
                "{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let root = std::env::current_dir().unwrap();
        let marker = root.join("ps-called");
        assert!(Command::new("ps").status().unwrap().success());
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "called");
        std::fs::remove_file(&marker).unwrap();

        let checkout = root.join("checkout");
        let nested = checkout.join("crates/app");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::create_dir(root.join("checkout-2")).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let tool = InFlightTool {
            key: "tool".into(),
            name: "bash".into(),
            started_at: None,
            arguments: None,
            command: None,
            pending_empty_input: false,
        };
        assert!(matches!(
            SystemStallProbe::default().process(&tool, Some(&checkout), 0, deadline),
            ProcessProbe::Unavailable(error) if error.contains("unsupported")
        ));
        let live = |path: &Path| stall_watchdog::live_process_in_worktree(path).unwrap();
        assert_eq!(live(&checkout), None);
        let mut program = Command::new("ping")
            .args(["-n", "60", "127.0.0.1"])
            .current_dir(&nested)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let pid = program.id();
        let seen = (
            live(&checkout),
            live(&root.join("checkout-2")),
            stall_watchdog::live_cargo_in_checkout(&checkout).unwrap(),
            stall_watchdog::checkout_process_commands(&checkout).unwrap(),
            stall_watchdog::process_cwd_snapshot().unwrap(),
        );
        let refusal = Mutex::new(String::new());
        let kept = skip_removal_given(&checkout, 0, Ok(seen.0), Some(&refusal));
        program.kill().unwrap();
        program.wait().unwrap();

        assert_eq!(seen.0, Some(pid));
        assert_eq!(seen.1, None, "a neighbour with the same prefix is free");
        assert_eq!(seen.2, None, "the program is no compiler");
        assert_eq!(seen.3.len(), 1, "{:?}", seen.3);
        assert_eq!(seen.3[0].0, pid);
        assert!(seen.3[0].1.eq_ignore_ascii_case("ping.exe"), "{:?}", seen.3);
        assert!(seen.4.iter().any(|(found, folder)| {
            *found == pid && prefrontal_process::paths_equal(folder, &nested)
        }));
        assert!(kept);
        assert_eq!(
            refusal.into_inner().unwrap(),
            format!("live process pid={pid} has cwd inside the worktree")
        );
        assert_eq!(live(&checkout), None);
        assert!(!skip_removal_given(&checkout, 0, Ok(None), None));
        assert!(!marker.exists(), "a process probe started ps.exe");
    }
}

/// How long after its work item closes a checkout held by a live process is retried
/// silently before a notice is sent. Tool providers shut down on their own grace after
/// their last route closes, so paging the head at once would chase a process that was
/// about to exit. The removal itself keeps retrying on the reclaim pass throughout.
///
/// Keep this above the reclaim cadence: a checkout still held when the next pass runs
/// after the grace is noticed exactly as before.
pub const LIVE_PROCESS_NOTICE_GRACE_MS: i64 = 3 * 60_000;

pub async fn live_holder_notice(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task: &str,
    path: &str,
    now: i64,
) -> Option<(String, String)> {
    let key = format!("worktree-live-cwd-{task}");
    if store.execution_has_closed_work_item(task) != Ok(true)
        || store.inbox_group_f_notice_exists("worktree_retention_notice", &key) != Ok(false)
    {
        return None;
    }
    // The grace starts at the latest stable close stamp: the item's close, or the task's
    // own terminal stamp when it finalized later. An unknown stamp fails open, so a held
    // checkout with no readable close is still noticed on its next pass.
    if let Some(closed_at) = live_holder_grace_start(store, task) {
        if now.saturating_sub(closed_at) < LIVE_PROCESS_NOTICE_GRACE_MS {
            return None;
        }
    }
    let root = PathBuf::from(path);
    let commands = tokio::task::spawn_blocking(move || {
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() && !asks_the_system(&root) {
            return simulated_cwd_probe(&root).map(|pid| {
                pid.into_iter()
                    .map(|pid| (pid, "test-process".to_string()))
                    .collect()
            });
        }
        crate::worker_liveness::stall_watchdog::checkout_process_commands(&root)
    })
    .await
    .ok()?
    .ok()?;
    if commands.is_empty() {
        return None;
    }
    let holders = commands
        .into_iter()
        .map(|(pid, command)| format!("PID {pid}: {command}"))
        .collect::<Vec<_>>()
        .join(", ");
    Some((key, format!("The work item for {path} is closed, but prefrontal can't remove that checkout while processes are working inside it: {holders}. Prefrontal never stops processes it didn't start. Stop them if they're leftovers, and the checkout is removed on the next cleanup pass.")))
}

/// Latest stable close stamp behind the notice grace: the linked work item's close, or
/// the task's own terminal stamp when finalization landed later. The maximum keeps the
/// notice silent for the full grace after the later of the two.
fn live_holder_grace_start(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task: &str,
) -> Option<i64> {
    let item_closed = store.execution_closed_at(task).ok().flatten();
    let task_closed = store.get_task(task).ok().flatten().and_then(|record| {
        [record.finalized_at, record.completed_at]
            .into_iter()
            .flatten()
            .max()
    });
    [item_closed, task_closed].into_iter().flatten().max()
}

fn log_activity_skip(worktree: &Path, reason: &str) {
    if logged_skips()
        .lock()
        .expect("worktree activity log poisoned")
        .insert(activity_key(worktree))
    {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(waiters) = activity_skip_waiters()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&activity_key(worktree))
        {
            for waiter in waiters {
                let _ = waiter.send(());
            }
        }
        eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: worktree cleanup skipped path={}: {reason}; retry on the next pass", worktree.display());
    }
}

// Test seam. The production cwd probe samples the whole machine's process table, which a test
// cannot control: on a loaded machine it times out (an unavailable probe is a skip), and a git
// hook's background helper from the test's own fixture setup can outlive its git command with
// its cwd inside the fixture. Either one turns cleanup tests into races. In test builds the
// guard therefore never reads the real process table: every worktree answers "no process"
// unless a test simulates activity for that exact path.

/// What the process-cwd probe answers for one simulated worktree.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Debug)]
pub enum TestCwdProbe {
    /// No process has its cwd inside the worktree. Every unsimulated path answers this.
    Idle,
    /// A process with this pid has its cwd inside the worktree.
    LiveProcess(u32),
    /// The probe could not answer (a timed-out listing, an earlier probe not yet reaped).
    Unavailable(String),
    /// Look at the real processes, as outside tests.
    System,
}

/// Where the guard reads a simulated worktree's newest build-output write from.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Debug)]
pub enum TestBuildRecency {
    /// The mtimes of `target` and `target/debug` on disk. Every unsimulated path uses this.
    FromDisk,
    /// The newest build-output write happened at this time, in epoch milliseconds.
    LastWriteAt(i64),
    /// The worktree has no build output, whatever is on disk.
    NoBuildOutput,
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Clone)]
struct Simulation {
    cwd: TestCwdProbe,
    recency: TestBuildRecency,
    probes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[cfg(any(test, feature = "test-support"))]
type Simulations = std::collections::HashMap<PathBuf, Simulation>;

#[cfg(any(test, feature = "test-support"))]
fn simulations() -> &'static Mutex<Simulations> {
    static SIMULATIONS: OnceLock<Mutex<Simulations>> = OnceLock::new();
    SIMULATIONS.get_or_init(Default::default)
}

/// Ends a path's activity simulation when dropped.
#[cfg(any(test, feature = "test-support"))]
pub struct WorktreeActivitySimulation(PathBuf, std::sync::Arc<std::sync::atomic::AtomicUsize>);

#[cfg(any(test, feature = "test-support"))]
impl WorktreeActivitySimulation {
    pub fn process_probes(&self) -> usize {
        self.1.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Drop for WorktreeActivitySimulation {
    fn drop(&mut self) {
        simulations()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.0);
    }
}

/// Make the activity guard see `cwd` and `recency` for exactly this worktree (matched by
/// canonical path) until the returned guard drops. A later call for the same path replaces it.
#[cfg(any(test, feature = "test-support"))]
#[must_use = "the simulation ends when the returned guard drops"]
pub fn simulate_worktree_activity(
    worktree: &Path,
    cwd: TestCwdProbe,
    recency: TestBuildRecency,
) -> WorktreeActivitySimulation {
    let key = activity_key(worktree);
    let probes = std::sync::Arc::default();
    simulations()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(
            key.clone(),
            Simulation {
                cwd,
                recency,
                probes: std::sync::Arc::clone(&probes),
            },
        );
    WorktreeActivitySimulation(key, probes)
}

#[cfg(any(test, feature = "test-support"))]
fn simulation_for(worktree: &Path) -> Option<Simulation> {
    simulations()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&activity_key(worktree))
        .cloned()
}

#[cfg(any(test, feature = "test-support"))]
fn simulated_cwd_probe(worktree: &Path) -> Result<Option<u32>, String> {
    match simulation_for(worktree).map(|simulation| {
        simulation
            .probes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        simulation.cwd
    }) {
        None | Some(TestCwdProbe::Idle) => Ok(None),
        Some(TestCwdProbe::LiveProcess(pid)) => Ok(Some(pid)),
        Some(TestCwdProbe::Unavailable(error)) => Err(error),
        Some(TestCwdProbe::System) => {
            crate::worker_liveness::stall_watchdog::live_process_in_worktree(worktree)
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
fn asks_the_system(worktree: &Path) -> bool {
    simulation_for(worktree)
        .is_some_and(|simulation| matches!(simulation.cwd, TestCwdProbe::System))
}
