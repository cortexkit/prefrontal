use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_core::manager::ManagerTaskRecord;
use prefrontal_core_store::CoreStoreError;
use tokio::time::Instant;

use crate::llm_runner_consumer::{task_run_state_lock, LlmRunnerRunState, LlmRunnerStreamCursor};

use super::work_service::WorkService;
use super::worker_read::WorkerReading;

const WINDOW: Duration = Duration::from_secs(5);

/// Keep only control-frame fields, never a copy of the active run, status or retries.
/// A poll can update those while a control window is open.
pub(super) struct ControlOverlay {
    session: Option<String>,
    active_run: Option<String>,
    latest_run: Option<String>,
    terminal_run: Option<String>,
    at: i64,
    step: Option<LlmRunnerStreamCursor>,
    tool_run: Option<String>,
    calls: BTreeSet<String>,
    results: BTreeSet<String>,
}
prefrontal_core::held_bytes!(ControlOverlay {
    session,
    active_run,
    latest_run,
    terminal_run,
    tool_run,
    calls,
    results
});

impl ControlOverlay {
    fn new(reading: &WorkerReading, state: &LlmRunnerRunState, at: i64) -> Self {
        Self {
            session: reading.session_id.clone(),
            active_run: state.active_run_id.clone(),
            latest_run: state.latest_run_id.clone(),
            terminal_run: state.control_terminal_run_id.clone(),
            at,
            step: state.control_step_cursor.clone(),
            tool_run: state.control_tool_run_id.clone(),
            calls: state.control_tool_calls.clone(),
            results: state.control_tool_results.clone(),
        }
    }

    fn matches(&self, task: &ManagerTaskRecord, state: &LlmRunnerRunState) -> bool {
        !super::work_prompt_items::is_terminal_state_token(task.public_state_token())
            && task.session_id == self.session
            && state.active_run_id == self.active_run
            && state.latest_run_id == self.latest_run
            && state.control_terminal_run_id == self.terminal_run
    }

    fn apply(&self, task: &ManagerTaskRecord, state: &mut LlmRunnerRunState) -> bool {
        if !self.matches(task, state) || state.last_control_event_at > Some(self.at) {
            return false;
        }
        state.last_control_event_at = Some(self.at);
        state.control_step_cursor.clone_from(&self.step);
        state.control_tool_run_id.clone_from(&self.tool_run);
        state.control_tool_calls.clone_from(&self.calls);
        state.control_tool_results.clone_from(&self.results);
        true
    }
}

#[derive(Default)]
pub(super) struct RunnerControlOverlays {
    windows: Mutex<Windows>,
    #[cfg(any(test, feature = "test-support"))]
    before_flush: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl RunnerControlOverlays {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("work.control_overlays", &self.windows);
    }
}

#[derive(Default)]
struct Windows {
    closed: bool,
    by_task: HashMap<String, Option<ControlOverlay>>,
}
prefrontal_core::held_bytes!(entries(by_task) Windows { by_task });

pub(super) enum Flush {
    Written(Option<Arc<WorkerReading>>),
    Obsolete,
    Conflict,
}

impl WorkService {
    pub(crate) fn runner_control_at(
        &self,
        task: &ManagerTaskRecord,
        state: &LlmRunnerRunState,
    ) -> Option<i64> {
        let windows = self.runner_control_overlays.windows.lock().unwrap();
        let pending_at = windows
            .by_task
            .get(&task.background_task_id)
            .and_then(Option::as_ref)
            .filter(|overlay| overlay.matches(task, state))
            .map(|overlay| overlay.at);
        state.last_control_event_at.max(pending_at)
    }

    /// Apply pending replay markers before folding another frame so a duplicate is
    /// recognized even before the first copy reaches SQLite.
    pub(super) fn fold_pending_runner_control(
        &self,
        reading: &WorkerReading,
        state: &mut LlmRunnerRunState,
    ) {
        let windows = self.runner_control_overlays.windows.lock().unwrap();
        if let Some(Some(overlay)) = windows.by_task.get(&reading.background_task_id) {
            overlay.apply(reading, state);
        }
    }

    /// Return true if a window is already open and this frame can wait. The first
    /// frame after a quiet period writes immediately; subsequent frames replace
    /// the trailing write without pushing its deadline back.
    pub(super) fn defer_runner_control(
        &self,
        reading: &WorkerReading,
        state: &LlmRunnerRunState,
        now: i64,
        lock: &Arc<tokio::sync::Mutex<()>>,
    ) -> bool {
        let mut windows = self.runner_control_overlays.windows.lock().unwrap();
        if windows.closed {
            return false;
        }
        let task = &reading.background_task_id;
        if let Some(pending) = windows.by_task.get_mut(task) {
            let at = state.last_control_event_at.unwrap_or(now);
            *pending = Some(ControlOverlay::new(reading, state, at));
            return true;
        }
        windows.by_task.insert(task.clone(), None);
        let (work, task, lock) = (self.clone(), task.clone(), Arc::clone(lock));
        let mut deadline = Instant::now() + WINDOW;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep_until(deadline).await;
                let _guard = lock.lock().await;
                match work.flush_runner_control(&task, None) {
                    Ok(Flush::Written(_)) => {}
                    Err(error) => {
                        tracing::warn!(%error, %task, "could not flush runner control overlay")
                    }
                    Ok(Flush::Obsolete | Flush::Conflict) => {
                        work.runner_control_overlays
                            .windows
                            .lock()
                            .unwrap()
                            .by_task
                            .remove(&task);
                        break;
                    }
                }
                deadline = Instant::now() + WINDOW;
            }
        });
        false
    }

    pub(super) fn take_runner_control(&self, task: &str) -> Option<ControlOverlay> {
        self.runner_control_overlays
            .windows
            .lock()
            .unwrap()
            .by_task
            .get_mut(task)
            .and_then(Option::take)
    }

    /// The caller holds the task's run-state lock. A barrier frame can supply the
    /// durable reading it already has; timers and shutdown read it here instead.
    pub(super) fn flush_runner_control(
        &self,
        task: &str,
        reading: Option<&Arc<WorkerReading>>,
    ) -> Result<Flush, CoreStoreError> {
        let Some(overlay) = self.take_runner_control(task) else {
            return Ok(Flush::Obsolete);
        };
        let result = match reading {
            Some(reading) => self.persist_runner_control(reading, &overlay, false),
            None => self.persist_delayed_runner_control(task, &overlay),
        };
        if result.is_err() {
            if let Some(pending) = self
                .runner_control_overlays
                .windows
                .lock()
                .unwrap()
                .by_task
                .get_mut(task)
            {
                *pending = Some(overlay);
            }
        }
        result
    }

    fn persist_delayed_runner_control(
        &self,
        task: &str,
        overlay: &ControlOverlay,
    ) -> Result<Flush, CoreStoreError> {
        for _ in 0..2 {
            let Some(reading) = self.worker_reads.by_id(&self.ctx.store, task)? else {
                return Ok(Flush::Obsolete);
            };
            match self.persist_runner_control(&reading, overlay, true)? {
                Flush::Conflict => continue,
                outcome => return Ok(outcome),
            }
        }
        Err(CoreStoreError::new(
            "task changed twice while flushing a runner control overlay".into(),
        ))
    }

    fn persist_runner_control(
        &self,
        reading: &Arc<WorkerReading>,
        overlay: &ControlOverlay,
        fenced: bool,
    ) -> Result<Flush, CoreStoreError> {
        let mut state = reading.state.clone();
        if !overlay.apply(reading, &mut state) {
            return Ok(Flush::Obsolete);
        }
        let value = super::run_overlay::run_overlay(&state)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        // The frame's control clock is its receipt time, but persisting it must
        // not move the heartbeat row's update time behind a newer status write.
        let updated_at = reading
            .heartbeat_updated_at()
            .unwrap_or(overlay.at)
            .max(overlay.at);
        let snapshot = if fenced {
            #[cfg(any(test, feature = "test-support"))]
            if let Some(before_flush) = self
                .runner_control_overlays
                .before_flush
                .lock()
                .unwrap()
                .take()
            {
                before_flush();
            }
            let (current, snapshot) = self.worker_reads.write_overlay_if_current(
                &self.ctx.store,
                reading,
                value,
                updated_at,
            )?;
            if !current {
                return Ok(Flush::Conflict);
            }
            snapshot
        } else {
            self.worker_reads
                .write_overlay(&self.ctx.store, reading, value, updated_at)?
        };
        Ok(Flush::Written(snapshot.and_then(|snapshot| {
            self.worker_reads.remember_overlay(reading, snapshot, state)
        })))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn before_runner_control_flush_for_test(
        &self,
        before_flush: impl FnOnce() + Send + 'static,
    ) {
        *self.runner_control_overlays.before_flush.lock().unwrap() = Some(Box::new(before_flush));
    }

    /// Stop deferring control frames and persist the last overlay of each task.
    pub async fn drain_runner_control_on_shutdown(&self) {
        let tasks: Vec<_> = {
            let mut windows = self.runner_control_overlays.windows.lock().unwrap();
            windows.closed = true;
            windows.by_task.keys().cloned().collect()
        };
        let mut drains = tokio::task::JoinSet::new();
        for task in tasks {
            let work = self.clone();
            drains.spawn(async move {
                let lock = task_run_state_lock(&work.llm_runner_task_locks, &task).await;
                let _guard = lock.lock().await;
                if let Err(error) = work.flush_runner_control(&task, None) {
                    tracing::warn!(%error, %task, "could not flush runner control overlay at shutdown");
                }
            });
        }
        while let Some(outcome) = drains.join_next().await {
            if let Err(error) = outcome {
                tracing::warn!(%error, "runner control overlay shutdown flush failed");
            }
        }
    }
}
