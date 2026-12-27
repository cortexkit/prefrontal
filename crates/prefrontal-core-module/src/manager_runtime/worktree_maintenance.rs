use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

use super::{
    worktree_timing, ManagerRuntime, RecoveryIterationTelemetry, RecoveryPhaseWatch,
    WorktreePoolTickTelemetry, WorktreeReclaimTickTelemetry, WORKTREE_MARKER_PRUNE_INTERVAL_MS,
    WORKTREE_RECLAIM_INTERVAL_MS,
};
use crate::worktree::WorktreesConfig;
use crate::worktree_runtime::janitor::{
    project_io::FolderProgress, run_artifact_prune_pass, ArtifactPruneSchedule,
};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

const FOLDER_WAIT_WARN_INTERVAL: Duration = Duration::from_secs(60 * 60);

#[derive(Default)]
pub(super) struct WorktreeMaintenance {
    running: Option<RunningMaintenance>,
    last_folder_warning: Option<Instant>,
    artifact_task: Option<JoinHandle<Duration>>,
}

struct RunningMaintenance {
    progress: Arc<FolderProgress>,
    task: JoinHandle<MaintenanceSample>,
}

#[derive(Default)]
struct MaintenanceSample {
    elapsed_ms: u64,
    reclaim: WorktreeReclaimTickTelemetry,
    pool: WorktreePoolTickTelemetry,
    steps: Vec<worktree_timing::StepTiming>,
}

impl WorktreeMaintenance {
    fn launch_artifacts(
        &mut self,
        runtime: &ManagerRuntime,
        now: i64,
    ) -> Option<JoinHandle<Duration>> {
        if self
            .artifact_task
            .as_ref()
            .is_some_and(|task| !task.is_finished())
        {
            return None;
        }
        let finished = self.artifact_task.take();
        let schedule = Arc::clone(&runtime.artifact_prune_schedule);
        if schedule.claim_artifact_pass(now, WORKTREE_RECLAIM_INTERVAL_MS) {
            let store = Arc::clone(&runtime.store);
            let root = runtime.core_ctx.project_root.clone();
            #[cfg(any(test, feature = "test-support"))]
            let probe = Arc::clone(&runtime.recovery_cadence_probe);
            self.artifact_task = Some(tokio::spawn(async move {
                let started = Instant::now();
                #[cfg(any(test, feature = "test-support"))]
                probe
                    .artifact_passes_started
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                run_artifact_prune_pass(
                    store,
                    schedule,
                    root,
                    now,
                    WORKTREE_MARKER_PRUNE_INTERVAL_MS,
                )
                .await;
                #[cfg(any(test, feature = "test-support"))]
                probe.artifact_pass_finished.notify_one();
                started.elapsed()
            }));
        }
        finished
    }

    fn folder_warning(&mut self, now: Instant, schedule: &ArtifactPruneSchedule) -> Option<String> {
        if self
            .last_folder_warning
            .is_some_and(|last| now.saturating_duration_since(last) < FOLDER_WAIT_WARN_INTERVAL)
        {
            return None;
        }
        let (elapsed, folder) = self.running.as_ref()?.progress.oldest_wait(now)?;
        if !schedule.admit_folder_warning(&folder, now) {
            return None;
        }
        self.last_folder_warning = Some(now);
        Some(format!(
            "[{PREFRONTAL_MODULE_ID}] WARN: worktree maintenance: project folder I/O has waited {}ms: {}",
            elapsed.as_millis(),
            folder.display(),
        ))
    }

    fn launch(
        &mut self,
        runtime: Arc<ManagerRuntime>,
        now: i64,
        configured_markers: Option<WorktreesConfig>,
    ) -> (bool, Option<JoinHandle<MaintenanceSample>>) {
        if self
            .running
            .as_ref()
            .is_some_and(|run| !run.task.is_finished())
        {
            if let Some(line) =
                self.folder_warning(Instant::now(), &runtime.artifact_prune_schedule)
            {
                eprintln!("{line}");
            }
            return (false, None);
        }
        let finished = self.running.take().map(|run| run.task);
        let progress = Arc::new(FolderProgress::default());
        let task = tokio::spawn(prefrontal_core::write_ledger::store_labelled(
            "recovery_loop:worktree_maintenance",
            run_project_maintenance(runtime, now, Arc::clone(&progress), configured_markers),
        ));
        self.running = Some(RunningMaintenance { progress, task });
        (true, finished)
    }
}

impl ManagerRuntime {
    pub(super) async fn run_recovery_worktree_maintenance(
        self: &Arc<Self>,
        now: i64,
        lane: &Mutex<WorktreeMaintenance>,
        phase_watch: &RecoveryPhaseWatch,
        recovery_telemetry: &mut RecoveryIterationTelemetry,
    ) {
        // Prune local markers here, but do not await maintenance that opens project
        // folders. Report its timings in the first summary after it finishes.
        let phase_started = phase_watch.enter("worktree_maintenance");
        let (launched, completed, marker_steps) = self.run_worktree_maintenance(now, lane).await;
        recovery_telemetry.record("worktree_maintenance", phase_started, usize::from(launched));
        phase_watch.idle();
        recovery_telemetry.record_worktree_steps(marker_steps);
        let completed_passes = usize::from(completed.is_some());
        let maintenance = completed.unwrap_or_default();
        let reclaim_tick = maintenance.reclaim;
        let pool_tick = maintenance.pool;
        recovery_telemetry.record_millis(
            "evidence_reclaim",
            reclaim_tick.evidence_reclaim_duration_ms,
            reclaim_tick.evidence_reclaim_rows,
        );
        recovery_telemetry.record_bytes(
            "terminal_cache_purge",
            reclaim_tick.terminal_cache_purge_duration_ms,
            reclaim_tick.terminal_cache_purge_bytes,
        );
        recovery_telemetry.record_millis(
            "worktree_maintenance_background",
            maintenance
                .elapsed_ms
                .saturating_sub(pool_tick.discovery_duration_ms)
                .saturating_sub(reclaim_tick.evidence_reclaim_duration_ms)
                .saturating_sub(reclaim_tick.terminal_cache_purge_duration_ms),
            completed_passes,
        );
        recovery_telemetry.record_millis(
            "pool_discovery",
            pool_tick.discovery_duration_ms,
            pool_tick.discovery_population,
        );
        recovery_telemetry.record_worktree_steps(maintenance.steps);
    }

    async fn run_worktree_maintenance(
        self: &Arc<Self>,
        now: i64,
        lane: &Mutex<WorktreeMaintenance>,
    ) -> (
        bool,
        Option<MaintenanceSample>,
        Vec<worktree_timing::StepTiming>,
    ) {
        let config = self
            .core_ctx
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .clone();
        // An explicitly configured container may itself be in a protected folder.
        let (mut steps, configured_markers) =
            if matches!(config.root.as_deref(), None | Some("auto"))
                && config.reclaim_nested_containers.is_empty()
            {
                let (_, steps) = worktree_timing::collect(
                    self.worktree_runtime_prune_container_markers(now, config),
                )
                .await;
                (steps, None)
            } else {
                (Vec::new(), Some(config))
            };
        let (launched, finished, artifact_finished) = {
            let mut lane = lane.lock().unwrap();
            let artifact_finished = lane.launch_artifacts(self, now);
            let (launched, finished) = lane.launch(Arc::clone(self), now, configured_markers);
            (launched, finished, artifact_finished)
        };
        // Only handles that were already finished are returned to the recovery loop.
        if let Some(task) = artifact_finished {
            match task.await {
                Ok(duration) => steps.push(worktree_timing::StepTiming {
                    name: "worktree_prune_outputs",
                    duration,
                    calls: 1,
                }),
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: artifact prune pass failed: {error}")
                }
            }
        }
        let sample = match finished {
            Some(task) => match task.await {
                Ok(sample) => Some(sample),
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: worktree maintenance background pass failed: {error}");
                    None
                }
            },
            None => None,
        };
        (launched, sample, steps)
    }

    pub async fn recover_worktree_pool_rows(self: &Arc<Self>, now: i64) {
        self.checkouts
            .recover_worktree_pool_rows(self.as_ref(), now)
            .await
    }

    pub async fn maintain_worktree_pool_with_path_reader<F>(
        self: &Arc<Self>,
        now: i64,
        read_paths: F,
    ) -> WorktreePoolTickTelemetry
    where
        F: FnOnce() -> super::ManagerStoreResult<Vec<String>>,
    {
        self.checkouts
            .maintain_worktree_pool_with_path_reader(self.clone(), now, read_paths)
            .await
    }

    pub fn worktree_runtime_schedule_terminal_worktree_cache_purge(
        &self,
        task_id: &str,
    ) -> Option<crate::worktree_runtime::cache_timer::TerminalCacheTimer> {
        self.checkouts
            .schedule_terminal_worktree_cache_purge(task_id)
    }

    pub fn worktree_runtime_schedule_terminal_worktree_cache_purge_with_initial_retry_delay(
        &self,
        task_id: &str,
        initial_retry_delay_ms: u64,
    ) -> Option<crate::worktree_runtime::cache_timer::TerminalCacheTimer> {
        self.checkouts
            .schedule_terminal_worktree_cache_purge_with_initial_retry_delay(
                task_id,
                initial_retry_delay_ms,
            )
    }

    pub async fn worktree_runtime_purge_terminal_candidate_caches(
        &self,
        candidates: &mut [crate::disk_truth::DiskTruthCandidate],
        now: i64,
    ) -> u64 {
        self.checkouts
            .purge_terminal_candidate_caches(candidates, now)
            .await
    }
}

async fn run_project_maintenance(
    runtime: Arc<ManagerRuntime>,
    now: i64,
    progress: Arc<FolderProgress>,
    configured_markers: Option<WorktreesConfig>,
) -> MaintenanceSample {
    let started = Instant::now();
    let ((reclaim, pool), steps) =
        worktree_timing::collect_off_runtime(progress.track(async move {
            if let Some(config) = configured_markers {
                runtime
                    .worktree_runtime_prune_container_markers(now, config)
                    .await;
            }
            let reclaim = runtime.worktree_runtime_reclaim_with_project_io(now).await;
            runtime
                .checkouts
                .recover_worktree_pool_rows(runtime.as_ref(), now)
                .await;
            let pool = runtime
                .checkouts
                .maintain_worktree_pool(runtime.clone(), now)
                .await;
            (reclaim, pool)
        }))
        .await;
    MaintenanceSample {
        elapsed_ms: started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
        reclaim,
        pool,
        steps,
    }
}

#[cfg(test)]
mod tests {
    use super::super::{tests::runtime, AbortOnDrop};
    use super::*;
    use crate::worktree_runtime::janitor::project_io;
    use std::sync::atomic::Ordering;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recovery_loop_keeps_refreshing_while_a_project_folder_open_is_blocked() {
        use std::time::Duration;
        use tokio::sync::oneshot;
        use tokio::time::timeout;

        let runtime = runtime();
        let probe = Arc::clone(&runtime.recovery_cadence_probe);
        probe.cadence_ms.store(50, Ordering::SeqCst);
        let folder = runtime.core_ctx.project_root.canonicalize().unwrap();
        let (entered, opening) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        let gate = Mutex::new(Some((entered, blocked)));
        runtime
            .artifact_prune_schedule
            .set_before_folder_open(move |path| {
                if path == folder {
                    let gate = gate.lock().unwrap().take();
                    if let Some((entered, blocked)) = gate {
                        let _ = entered.send(());
                        // Dropping `release` on a failed assertion also unblocks the opener.
                        let _ = blocked.recv();
                    }
                }
            });
        let recovery = AbortOnDrop(runtime.spawn_recovery_cadence());
        let bound = Duration::from_secs(5);
        timeout(bound, opening)
            .await
            .expect("maintenance did not reach the injected opener")
            .unwrap();
        let first = runtime.checkouts.health().lock().unwrap().computed_at;
        assert!(first > 0);

        timeout(bound, async {
            loop {
                probe.recovery_pass_finished.notified().await;
                if runtime.checkouts.health().lock().unwrap().computed_at > first {
                    break;
                }
            }
        })
        .await
        .expect(
            "recovery must finish later phases and refresh health while project open is blocked",
        );
        assert_eq!(probe.artifact_passes_started.load(Ordering::SeqCst), 1);

        release.send(()).unwrap();
        timeout(bound, probe.artifact_pass_finished.notified())
            .await
            .expect("the released maintenance pass must finish");
        runtime
            .artifact_prune_schedule
            .make_artifact_pass_due_for_test();
        timeout(bound, async {
            loop {
                probe.artifact_pass_finished.notified().await;
                if probe.artifact_passes_started.load(Ordering::SeqCst) > 1 {
                    break;
                }
            }
        })
        .await
        .expect("another maintenance pass must finish after the opener is released");
        drop(recovery);
    }

    #[tokio::test]
    async fn recovery_loop_throttles_project_folder_warnings() {
        let progress = Arc::new(FolderProgress::default());
        let task = tokio::spawn(std::future::pending());
        let mut lane = WorktreeMaintenance {
            running: Some(RunningMaintenance {
                progress: progress.clone(),
                task,
            }),
            ..Default::default()
        };
        let schedule = ArtifactPruneSchedule::default();
        assert!(lane.folder_warning(Instant::now(), &schedule).is_none());
        progress
            .track(async {
                let _folder = project_io::enter("/project");
                let now = Instant::now() + Duration::from_secs(30);
                let line = lane.folder_warning(now, &schedule).unwrap();
                assert!(!schedule.admit_folder_warning(std::path::Path::new("/project"), now));
                let (_, elapsed) = line.split_once("project folder I/O has waited ").unwrap();
                assert!(
                    elapsed
                        .strip_suffix("ms: /project")
                        .unwrap()
                        .parse::<u64>()
                        .unwrap()
                        >= 30_000
                );
                assert!(lane
                    .folder_warning(
                        now + FOLDER_WAIT_WARN_INTERVAL - Duration::from_millis(1),
                        &schedule
                    )
                    .is_none());
                assert!(lane
                    .folder_warning(now + FOLDER_WAIT_WARN_INTERVAL, &schedule)
                    .is_some());
            })
            .await;
        lane.running.take().unwrap().task.abort();
    }
}
