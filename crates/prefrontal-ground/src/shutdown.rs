//! How prefrontal-core leaves once its daemon connection has ended.
//!
//! The daemon stops core (restart, reload, stop) in three steps: it closes route
//! admission and waits for in-flight requests, then closes the routes and sends a
//! GOODBYE on the module connection, then gives the process a fixed budget to exit
//! before killing it. Two shutdown boundaries keep core inside that budget:
//!
//! 1. The client cancels requests on module GOODBYE or EOF and bounds its writer
//!    at two seconds, even when a handler ignores cancellation. The shutdown
//!    ledger names unfinished requests before the runtime releases their tasks.
//!    A consumer closing its route does not end the module connection.
//! 2. Dropping the tokio runtime waits for every running `spawn_blocking` task.
//!    The binary shuts its runtime down with [`BLOCKING_WORK_GRACE`] instead.
//!
//! Core writes standard error straight to the supervisor's capture, so a child
//! process that inherited it holds nothing core waits for.
//!
//! Abandoning work at shutdown is the same event as the daemon's SIGKILL that
//! used to end these processes, only earlier and at an await point instead of at
//! an arbitrary instruction: every durable path core owns must already survive a
//! kill, and nothing here adds a new way to stop.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long the runtime shutdown waits for `spawn_blocking` work before leaving it.
///
/// Blocking work (worktree git operations, the module `bash` tool, comment
/// extraction) cannot be interrupted, and some of it runs for minutes. One second
/// lets work that is about to finish do so; the rest ends with the process.
pub const BLOCKING_WORK_GRACE: Duration = Duration::from_secs(1);

/// Test seam for the shutdown end-to-end test. With `PREFRONTAL_CORE_DIAGNOSTICS=1`
/// and this variable naming a file, core starts one `spawn_blocking` task and one
/// `sleep` child that inherits stderr, both running for ten minutes, after the
/// rig creates the same path with extension `ready`. The rig does that only
/// after a request round trip, so startup is not charged to the shutdown budget.
/// Core then writes `{"core_pid": .., "child_pid": ..}` to the original file. A file that already exists
/// means an earlier process did this, so the replacement process a restart starts
/// does nothing. The production launch sets neither variable, and builds without
/// the `test-support` feature (release builds) do not read it at all.
#[cfg(any(test, feature = "test-support"))]
pub const SHUTDOWN_HOLDERS_ENV: &str = "PREFRONTAL_CORE_TEST_SHUTDOWN_HOLDERS";

/// The requests core is serving, by label, so the shutdown line can name them.
#[derive(Default)]
pub struct RequestLedger {
    state: Mutex<LedgerState>,
}

#[derive(Default)]
struct LedgerState {
    next_id: u64,
    in_flight: HashMap<u64, String>,
    draining: bool,
    abandoned: HashMap<u64, String>,
}

/// One registered request. Dropping it deregisters the request.
pub struct LedgerEntry {
    ledger: Arc<RequestLedger>,
    id: u64,
    completed: bool,
}

impl RequestLedger {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Register a request under `label` (its method, or `tool_call.<name>`).
    pub fn begin(self: &Arc<Self>, label: impl Into<String>) -> LedgerEntry {
        let mut state = self.lock();
        let id = state.next_id;
        state.next_id += 1;
        state.in_flight.insert(id, label.into());
        LedgerEntry {
            ledger: Arc::clone(self),
            id,
            completed: false,
        }
    }

    /// Begin retaining requests dropped without a reply during module drain.
    /// The SDK joins those tasks before invoking the connection-end hook.
    pub fn start_draining(&self) {
        self.lock().draining = true;
    }

    /// Requests still running or dropped without a reply during module drain.
    pub fn unfinished(&self) -> Vec<String> {
        let state = self.lock();
        let mut in_flight: Vec<(u64, String)> = state
            .in_flight
            .iter()
            .chain(&state.abandoned)
            .map(|(id, label)| (*id, label.clone()))
            .collect();
        in_flight.sort_unstable_by_key(|(id, _)| *id);
        in_flight.into_iter().map(|(_, label)| label).collect()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LedgerState> {
        // A panic while holding this lock leaves only labels behind, which are
        // still fine to read.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl LedgerEntry {
    /// A handler that returned an outcome was not abandoned, even on refusal.
    pub fn complete(mut self) {
        self.completed = true;
    }

    /// Like [`Self::complete`], unless the SDK cancelled the request first. A
    /// cancelled request did not finish its work even when its handler returned:
    /// a work wait, for one, ends as soon as its call can no longer be kept alive.
    /// Left unfinished, it is named on the shutdown line when a drain cancelled it.
    pub fn finish(self, cancelled: bool) {
        if !cancelled {
            self.complete();
        }
    }
}

impl Drop for LedgerEntry {
    fn drop(&mut self) {
        let mut state = self.ledger.lock();
        if let Some(label) = state.in_flight.remove(&self.id) {
            if state.draining && !self.completed {
                state.abandoned.insert(self.id, label);
            }
        }
    }
}

/// What the process left behind when it exited, for the one shutdown line.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ExitReport {
    /// Requests abandoned during teardown or still in flight at exit.
    pub requests: Vec<String>,
    /// Blocking-pool work was still running when [`BLOCKING_WORK_GRACE`] ran out.
    pub blocking_work_left: bool,
    /// Background sidekick requests shutdown interrupted for boot to rerun.
    /// Counted separately because they are resumable under the same id, not
    /// abandoned tool calls.
    pub sidekick_interrupted: usize,
}

impl ExitReport {
    /// The single line core logs as it exits. `ending` says why serving stopped.
    pub fn line(&self, ending: &str) -> String {
        let mut abandoned = Vec::new();
        if !self.requests.is_empty() {
            abandoned.push(format!(
                "{} request(s) [{}]",
                self.requests.len(),
                self.requests.join(", ")
            ));
        }
        if self.sidekick_interrupted > 0 {
            abandoned.push(format!(
                "{} sidekick request(s) interrupted",
                self.sidekick_interrupted
            ));
        }
        if self.blocking_work_left {
            abandoned.push(format!(
                "blocking work still running after {} ms",
                BLOCKING_WORK_GRACE.as_millis()
            ));
        }
        let abandoned = if abandoned.is_empty() {
            "nothing".to_string()
        } else {
            abandoned.join("; ")
        };
        format!("[{PREFRONTAL_MODULE_ID}] shutdown: {ending}; exiting now; abandoned: {abandoned}")
    }
}

/// Shut the runtime down, waiting at most [`BLOCKING_WORK_GRACE`] for blocking
/// work. Returns whether blocking work was still running when that ran out.
pub fn shut_down_runtime(runtime: tokio::runtime::Runtime) -> bool {
    let started = Instant::now();
    runtime.shutdown_timeout(BLOCKING_WORK_GRACE);
    started.elapsed() >= BLOCKING_WORK_GRACE
}

/// Start the shutdown-test holders (see `SHUTDOWN_HOLDERS_ENV`) when both variables
/// ask for them. Must run inside the runtime. Does nothing in builds without the
/// `test-support` feature, so a release binary never starts them.
pub fn start_diagnostic_shutdown_holders() {
    #[cfg(any(test, feature = "test-support"))]
    start_shutdown_holders_from_env();
}

#[cfg(any(test, feature = "test-support"))]
fn start_shutdown_holders_from_env() {
    if std::env::var("PREFRONTAL_CORE_DIAGNOSTICS").ok().as_deref() != Some("1") {
        return;
    }
    let Some(path) = std::env::var_os(SHUTDOWN_HOLDERS_ENV).filter(|value| !value.is_empty())
    else {
        return;
    };
    let path = std::path::PathBuf::from(path);
    if path.exists() {
        return;
    }
    tokio::spawn(async move {
        // Catalog visibility precedes HELLO_ACK initialization. Wait for the rig's
        // successful request round trip before installing the shutdown-only holders.
        while !path.with_extension("ready").exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        const HOLD: Duration = Duration::from_secs(600);
        tokio::task::spawn_blocking(|| std::thread::sleep(HOLD));
        // Keep stderr inherited but isolate the test holder from the module's
        // process group. Otherwise the daemon's group reap closes the pipe
        // during restart and the fixture cannot prove core stopped waiting for it.
        let mut command = prefrontal_process::Command::new("sleep");
        #[cfg(unix)]
        command.setsid();
        let child = command
            .arg(HOLD.as_secs().to_string())
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .spawn();
        let child_pid = match child {
            Ok(child) => child.id(),
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] shutdown holders: cannot start sleep: {error}");
                return;
            }
        };
        let body = serde_json::json!({ "core_pid": std::process::id(), "child_pid": child_pid });
        let staging = path.with_extension("staging");
        let written = std::fs::write(&staging, body.to_string())
            .and_then(|()| std::fs::rename(&staging, &path));
        if let Err(error) = written {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] shutdown holders: cannot write {}: {error}",
                path.display()
            );
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ledger_names_unfinished_requests_in_arrival_order() {
        let ledger = RequestLedger::new();
        let finished = ledger.begin("work.show");
        let _stuck = ledger.begin("tool_call.bash");
        let _open = ledger.begin("session.subscribe");
        drop(finished);
        assert_eq!(
            ledger.unfinished(),
            vec![
                "tool_call.bash".to_string(),
                "session.subscribe".to_string()
            ]
        );
    }

    #[test]
    fn a_request_the_drain_cancelled_stays_unfinished_after_its_handler_returns() {
        let ledger = RequestLedger::new();
        let cancelled = ledger.begin("tool_call.work:wait");
        let answered = ledger.begin("work.show");
        ledger.start_draining();
        cancelled.finish(true);
        answered.finish(false);
        assert_eq!(ledger.unfinished(), vec!["tool_call.work:wait".to_string()]);
    }

    #[test]
    fn the_shutdown_line_names_each_kind_of_abandoned_work() {
        let clean = ExitReport::default();
        assert_eq!(
            clean.line("the daemon connection ended"),
            prefrontal_core::module_name!(
                "[",
                "] shutdown: the daemon connection ended; exiting now; abandoned: nothing"
            )
        );
        let report = ExitReport {
            requests: vec!["tool_call.bash".to_string()],
            blocking_work_left: true,
            sidekick_interrupted: 0,
        };
        assert_eq!(
            report.line("the daemon connection ended"),
            prefrontal_core::module_name!(
                "[",
                "] shutdown: the daemon connection ended; exiting now; abandoned: \
             1 request(s) [tool_call.bash]; blocking work still running after 1000 ms"
            )
        );
    }
}
