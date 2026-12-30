//! Bounded cleanup of regenerable build output.

use super::Checkouts;
use crate::clock::now_ms;
use crate::worktree_runtime::timing as worktree_timing;

impl Checkouts {
    pub fn schedule_terminal_worktree_cache_purge(
        &self,
        task_id: &str,
    ) -> Option<crate::worktree_runtime::cache_timer::TerminalCacheTimer> {
        self.schedule_terminal_worktree_cache_purge_with_initial_retry_delay(task_id, 1_000)
    }

    /// The scheduled cache purge retries after activity defers deletion; tests shorten that delay without skipping the retry.
    pub fn schedule_terminal_worktree_cache_purge_with_initial_retry_delay(
        &self,
        task_id: &str,
        initial_retry_delay_ms: u64,
    ) -> Option<crate::worktree_runtime::cache_timer::TerminalCacheTimer> {
        use crate::checkouts::caches::{
            run_terminal_cache_pass, terminal_cache_windows,
            terminal_worktree_cache_purge_due_in_store, TerminalCachePurgeMode,
        };
        use crate::checkouts::reclaim::{
            task_is_terminal_for_worktree_reclaim, worktree_resume_retention_active,
        };
        use crate::checkouts::remove::WORKTREE_BUSY_RETRY_WINDOW_MS;
        use crate::worktree_runtime::cache_timer::{retry_until_idle, TimerRetry};
        let config = self
            .settings
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .clone();
        if config.inactive_timeout_ms <= 0 {
            return None;
        }
        let task = terminal_cache_task(
            self.store.as_ref(),
            task_id,
            task_is_terminal_for_worktree_reclaim,
        )?;
        let task_path = parse_worktree(&task)?.path;
        if !task_is_terminal_for_worktree_reclaim(&task) {
            return None;
        }
        let now = now_ms();
        let delay_ms =
            if terminal_worktree_cache_purge_due_in_store(self.store.as_ref(), &task, now, &config)
            {
                0
            } else {
                let (inactive, review) =
                    terminal_cache_windows(self.store.as_ref(), &task, now, &config);
                let window = if task.task_state.as_deref() == Some("completed") {
                    review
                } else {
                    inactive
                };
                let mut due_at = task
                    .completed_at
                    .unwrap_or(0)
                    .max(task.time_updated)
                    .saturating_add(window);
                if task.public_state_token() == "interrupt"
                    && worktree_resume_retention_active(
                        self.store.as_ref(),
                        &task,
                        now,
                        config.review_grace_ms,
                    )
                {
                    due_at = due_at.max(
                        task.completed_at
                            .unwrap_or(task.time_updated)
                            .saturating_add(24 * 60 * 60_000),
                    );
                }
                due_at.saturating_sub(now).max(0)
            };
        let run_anchor = task.started_at.unwrap_or(task.time_created);
        let ops = self.slots.clone();
        let store = Arc::clone(&self.store);
        let worktrees = Arc::clone(&self.settings.worktrees);
        let task_id = task_id.to_string();
        Some(self.terminal_cache_state.start_or_join(
            &task_id,
            run_anchor,
            retry_until_idle(
                delay_ms as u64,
                initial_retry_delay_ms,
                WORKTREE_BUSY_RETRY_WINDOW_MS,
                {
                    let task_id = task_id.clone();
                    move || {
                        // Honor policy changes made while this timer was waiting.
                        let config = worktrees.lock().expect("worktrees poisoned").clone();
                        let (store, ops, task_id, task_path) = (
                            Arc::clone(&store),
                            ops.clone(),
                            task_id.clone(),
                            task_path.clone(),
                        );
                        async move {
                            run_terminal_cache_pass(config.clone(), move |mut pass| async move {
                                let Some(guard) = ops.claim(&task_id, "terminal cache purge")
                                else {
                                    crate::worktree_runtime::cache_diagnostics::record(
                                        &task_id,
                                        Path::new(&task_path),
                                        "operation",
                                        "operation_busy",
                                        "cache purge operation slot is occupied",
                                    );
                                    return Some(TimerRetry::OperationBusy);
                                };
                                pass.purge(
                                    guard,
                                    store,
                                    task_id,
                                    run_anchor,
                                    None,
                                    now_ms(),
                                    config,
                                    TerminalCachePurgeMode::Scheduled,
                                )
                                .0
                                .retry
                                .map(TimerRetry::Activity)
                            })
                            .await
                            .flatten()
                        }
                    }
                },
            ),
        ))
    }

    pub async fn purge_terminal_candidate_caches(
        &self,
        candidates: &mut [crate::disk_truth::DiskTruthCandidate],
        now: i64,
    ) -> u64 {
        use crate::checkouts::caches::{
            run_terminal_cache_pass, terminal_cache_sweep_due,
            terminal_worktree_cache_purge_due_in_store, TerminalCachePurgeMode,
            TERMINAL_CACHE_SWEEP_CHUNK,
        };
        use crate::checkouts::preserve::worktree_preservation_waits_for_owner;
        use crate::checkouts::reclaim::task_is_terminal_for_worktree_reclaim;
        use crate::checkouts::remove::cleanup_slot_busy;
        let _step = worktree_timing::Step::enter("worktree_terminal_caches");
        // Skip this pass's purge while a removal holds the cleanup slot,
        // rather than holding the whole reclaim pass behind it.
        if cleanup_slot_busy() {
            return 0;
        }
        let config = self
            .settings
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .clone();
        let store = Arc::clone(&self.store);
        let ops = self.slots.clone();
        let row_cursor_slot = Arc::clone(&self.terminal_cache_state.row_cursor);
        let disk_cursor_slot = Arc::clone(&self.terminal_cache_state.disk_cursor);
        let projects = self.projects.load();
        let pass_candidates = candidates.to_vec();
        let health = Arc::clone(&self.health);
        let Some((bytes, updated)) =
            run_terminal_cache_pass(config.clone(), move |mut pass| async move {
                let mut candidates = pass_candidates;
                let mut bytes_reclaimed = 0_u64;
                // The sweep also reads terminal task rows from the store: completion timers are lost on
                // restart, and finalized tasks or tasks whose checkout reclaim was deferred can still own
                // build output. A bounded page that rotates through the rows also reaches checkouts that
                // started as pre-warmed pool slots (`pool-N` paths), without scanning sibling folders.
                let row_cursor = row_cursor_slot
                    .lock()
                    .expect("cache sweep cursor poisoned")
                    .clone();
                let rows = worktree_timing::measure("worktree_cache_rows", || {
                    store.terminal_worktree_cache_page(&row_cursor, TERMINAL_CACHE_SWEEP_CHUNK)
                });
                // Enumerated checkout paths go first and task rows second, but when rows are waiting the
                // paths get only part of the pass, so a long backlog of paths cannot starve the rows.
                let disk_quota = match &rows {
                    Ok(rows) if !rows.is_empty() => pass.max_checkouts - pass.max_checkouts / 2,
                    _ => pass.max_checkouts,
                };
                let mut visited_tasks = HashSet::new();
                // Rotate batches of enumerated checkout paths separately from database
                // task rows. Ineligible paths in the first batch must not prevent later
                // batches from visiting checkouts whose caches can be removed, and a pass
                // that runs out of budget resumes at the first path it did not reach.
                let start = if candidates.is_empty() {
                    0
                } else {
                    *disk_cursor_slot.lock().expect("disk cache cursor poisoned") % candidates.len()
                };
                let mut disk_visited = 0;
                while disk_visited < TERMINAL_CACHE_SWEEP_CHUNK.min(candidates.len())
                    && !pass.exhausted()
                    && pass.visited < disk_quota
                {
                    let index = (start + disk_visited) % candidates.len();
                    disk_visited += 1;
                    let candidate = &mut candidates[index];
                    if worktree_preservation_waits_for_owner(&health, &candidate.task_id) {
                        continue;
                    }
                    if store.is_task_paused(&candidate.task_id).unwrap_or(true) {
                        continue;
                    }
                    visited_tasks.insert(candidate.task_id.clone());
                    let Some(task) = terminal_cache_task(&store, &candidate.task_id, |task| {
                        task_is_terminal_for_worktree_reclaim(task)
                            && !terminal_cache_sweep_due(task, now, &config)
                    }) else {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &candidate.task_id,
                            &candidate.path,
                            "eligibility",
                            "task_unavailable",
                            "disk owner absent or store lookup failed",
                        );
                        continue;
                    };
                    let idle_due = terminal_cache_sweep_due(&task, now, &config);
                    if !idle_due
                        && !terminal_worktree_cache_purge_due_in_store(
                            store.as_ref(),
                            &task,
                            now,
                            &config,
                        )
                    {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &candidate.task_id,
                            &candidate.path,
                            "eligibility",
                            "not_due",
                            "disk owner not terminal, retained for recovery or too young",
                        );
                        continue;
                    }
                    let Some(bound) = parse_worktree(&task) else {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &candidate.task_id,
                            &candidate.path,
                            "ownership",
                            "worktree_unavailable",
                            "no current worktree record",
                        );
                        continue;
                    };
                    let _folder =
                        crate::worktree_runtime::janitor::project_io::enter(&bound.repo_root);
                    if finalized_git_free_husk(&store, &task, Path::new(&bound.path)) {
                        continue;
                    }
                    if crate::worktree_runtime::cache_scan::unchanged(&task, &bound.path, idle_due)
                    {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &candidate.task_id,
                            &candidate.path,
                            "selection",
                            "unchanged_since_clean_scan",
                            "an earlier scan found no build output and nothing has changed since",
                        );
                        continue;
                    }
                    if crate::execution_binding::verify(
                        projects.as_ref(),
                        store.as_ref(),
                        &bound,
                        true,
                    )
                    .await
                    .is_err()
                    {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &candidate.task_id,
                            &candidate.path,
                            "identity",
                            "identity_unverifiable",
                            "execution binding verification refused",
                        );
                        continue;
                    }
                    let Some(guard) = ops.claim(&candidate.task_id, "terminal cache purge") else {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &candidate.task_id,
                            &candidate.path,
                            "operation",
                            "operation_busy",
                            "disk cache purge operation slot is occupied",
                        );
                        continue;
                    };
                    let run_anchor = task.started_at.unwrap_or(task.time_created);
                    let (attempt, witnessed) = pass.purge(
                        guard,
                        Arc::clone(&store),
                        candidate.task_id.clone(),
                        run_anchor,
                        Some(candidate.clone()),
                        now,
                        config.clone(),
                        TerminalCachePurgeMode::IdleSweep,
                    );
                    if let Some(witnessed) = witnessed {
                        bytes_reclaimed = bytes_reclaimed.saturating_add(attempt.bytes);
                        *candidate = witnessed;
                    }
                }
                *disk_cursor_slot.lock().expect("disk cache cursor poisoned") =
                    if candidates.is_empty() {
                        0
                    } else {
                        (start + disk_visited) % candidates.len()
                    };
                let Ok(task_paths) = rows else {
                    return (bytes_reclaimed, candidates);
                };
                let mut rows_visited = 0;
                while rows_visited < task_paths.len() && !pass.exhausted() {
                    let (task_id, recorded_path) = &task_paths[rows_visited];
                    rows_visited += 1;
                    let folder = recorded_path
                        .as_deref()
                        .and_then(crate::worktree_runtime::janitor::project_io::enter);
                    if worktree_preservation_waits_for_owner(&health, task_id)
                        || visited_tasks.contains(task_id)
                        || crate::worktree_runtime::cache_diagnostics::recorded_checkout_absent(
                            task_id,
                            recorded_path.as_deref(),
                        )
                    {
                        continue;
                    }
                    drop(folder);
                    let task_id = task_id.clone();
                    if store.is_task_paused(&task_id).unwrap_or(true) {
                        continue;
                    }
                    visited_tasks.insert(task_id.clone());
                    let Some(task) = terminal_cache_task(&store, &task_id, |task| {
                        task_is_terminal_for_worktree_reclaim(task)
                            && !terminal_cache_sweep_due(task, now, &config)
                    }) else {
                        continue;
                    };
                    let Some(bound) = parse_worktree(&task) else {
                        continue;
                    };
                    let _folder =
                        crate::worktree_runtime::janitor::project_io::enter(&bound.repo_root);
                    if finalized_git_free_husk(&store, &task, Path::new(&bound.path)) {
                        continue;
                    }
                    let idle_due = terminal_cache_sweep_due(&task, now, &config);
                    if !Path::new(&bound.path).is_dir()
                        || (!idle_due
                            && !terminal_worktree_cache_purge_due_in_store(
                                store.as_ref(),
                                &task,
                                now,
                                &config,
                            ))
                    {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &task_id,
                            Path::new(&bound.path),
                            "eligibility",
                            "not_due_or_absent",
                            "row owner has no live checkout or is not cache-eligible",
                        );
                        continue;
                    }
                    if crate::worktree_runtime::cache_scan::unchanged(&task, &bound.path, idle_due)
                    {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &task_id,
                            Path::new(&bound.path),
                            "selection",
                            "unchanged_since_clean_scan",
                            "an earlier scan found no build output and nothing has changed since",
                        );
                        continue;
                    }
                    if crate::execution_binding::verify(
                        projects.as_ref(),
                        store.as_ref(),
                        &bound,
                        true,
                    )
                    .await
                    .is_err()
                    {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &task_id,
                            Path::new(&bound.path),
                            "identity",
                            "identity_unverifiable",
                            "row execution binding verification refused",
                        );
                        continue;
                    }
                    let Some(guard) = ops.claim(&task_id, "terminal cache purge") else {
                        crate::worktree_runtime::cache_diagnostics::record(
                            &task_id,
                            Path::new(&bound.path),
                            "operation",
                            "operation_busy",
                            "row cache purge operation slot is occupied",
                        );
                        continue;
                    };
                    let run_anchor = task.started_at.unwrap_or(task.time_created);
                    let (attempt, _) = pass.purge(
                        guard,
                        Arc::clone(&store),
                        task_id,
                        run_anchor,
                        None,
                        now,
                        config.clone(),
                        TerminalCachePurgeMode::IdleSweep,
                    );
                    bytes_reclaimed = bytes_reclaimed.saturating_add(attempt.bytes);
                }
                // A pass that ran out of budget resumes after the last row it reached; a full page
                // continues from its end; a short page wraps around to the first row.
                *row_cursor_slot.lock().expect("cache sweep cursor poisoned") =
                    if rows_visited < task_paths.len() {
                        if rows_visited == 0 {
                            row_cursor
                        } else {
                            task_paths[rows_visited - 1].0.clone()
                        }
                    } else if task_paths.len() == TERMINAL_CACHE_SWEEP_CHUNK {
                        task_paths
                            .last()
                            .map(|(id, _)| id.clone())
                            .unwrap_or_default()
                    } else {
                        String::new()
                    };
                (bytes_reclaimed, candidates)
            })
            .await
        else {
            return 0;
        };
        candidates.clone_from_slice(&updated);
        bytes
    }
}

use super::pool::worktree_path_held_by_live_pool_slot;
use super::reclaim::{
    task_is_terminal_for_worktree_reclaim, worktree_reclaim_due, worktree_resume_retention_active,
};
use super::remove::worktree_removal_permits;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_runtime::service_items::{
    finalized_git_free_husk, worktree_manual_recovery_required, WorktreeOpGuard,
};
use crate::worktree_runtime::{interrupted_attempt_carried, terminal_cache_task};
use prefrontal_core::manager::store::{ManagerTaskStore, WorktreeCasOutcome};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
#[cfg(any(test, feature = "test-support"))]
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(any(test, feature = "test-support"))]
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Resumable failures retain their checkout through recovery, but only keep build output briefly.
pub const PARKED_BUILD_OUTPUT_GRACE_MS: i64 = 5 * 60_000;
pub const TERMINAL_CACHE_IDLE_MS: i64 = 60 * 60_000;

pub const TERMINAL_CACHE_SWEEP_CHUNK: usize = 32;
/// Keep the entire pass, including process sampling, store reads and admission checks, off
/// request workers. Share the removal slot with checkout and evidence cleanup; the runtime
/// handle then drives checkout ownership lookups with the pass polled on a blocking thread.
/// Move the slot into the closure so cancellation cannot release it while deletion still runs.
pub async fn run_terminal_cache_pass<F, Fut, T>(
    config: crate::worktree::WorktreesConfig,
    run: F,
) -> Option<T>
where
    F: FnOnce(TerminalCachePass) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send,
    T: Send + 'static,
{
    if !config.build_output_cleanup.enabled {
        return None;
    }
    let slot = worktree_removal_permits().acquire_owned().await.ok()?;
    let runtime = tokio::runtime::Handle::current();
    let joined = tokio::task::spawn_blocking(
        crate::worktree_runtime::janitor::project_io::wrap_blocking(move || {
            runtime.block_on(async move {
                let pass = TerminalCachePass::begin(&config, slot);
                Some(run(pass).await)
            })
        }),
    )
    .await;
    // A panic inside one pass must not take down the timer or reclaim loop that
    // started it: log it by name and let the next pass try again.
    match joined {
        Ok(outcome) => outcome,
        Err(error) => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] ERROR: build-output cleanup pass failed: {error}");
            None
        }
    }
}

/// One bounded cleanup pass. It holds the cleanup slot, visits at most
/// `max_checkouts_per_pass` checkouts within `pass_budget_ms`, and shares one process sample
/// across all of them. Callers stop when `exhausted` says so and resume from their cursor on the
/// next pass.
pub struct TerminalCachePass {
    _slot: tokio::sync::OwnedSemaphorePermit,
    started: Instant,
    pub visited: usize,
    pub max_checkouts: usize,
    budget: Duration,
    processes: Arc<crate::worktree_runtime::activity::ProcessSnapshot>,
}

impl TerminalCachePass {
    /// Sample processes only after the caller has acquired the cleanup slot and moved off workers.
    fn begin(
        config: &crate::worktree::WorktreesConfig,
        slot: tokio::sync::OwnedSemaphorePermit,
    ) -> Self {
        let limits = &config.build_output_cleanup;
        #[cfg(any(test, feature = "test-support"))]
        observe_terminal_cache_pass(config);
        Self {
            _slot: slot,
            started: Instant::now(),
            visited: 0,
            max_checkouts: limits.max_checkouts_per_pass.max(1),
            budget: Duration::from_millis(limits.pass_budget_ms),
            processes: Arc::new(crate::worktree_runtime::activity::ProcessSnapshot::new()),
        }
    }

    pub fn exhausted(&self) -> bool {
        self.visited >= self.max_checkouts || self.started.elapsed() >= self.budget
    }

    /// Purge one checkout on the pass's blocking thread, counting it against this pass. The task must
    /// still be in the run that `run_anchor` names and still terminal; otherwise nothing happens.
    #[allow(clippy::too_many_arguments)]
    pub fn purge(
        &mut self,
        guard: WorktreeOpGuard,
        store: Arc<AlfonsoCoreStore>,
        task_id: String,
        run_anchor: i64,
        mut candidate: Option<crate::disk_truth::DiskTruthCandidate>,
        now: i64,
        config: crate::worktree::WorktreesConfig,
        mode: TerminalCachePurgeMode,
    ) -> (
        CachePurgeAttempt,
        Option<crate::disk_truth::DiskTruthCandidate>,
    ) {
        self.visited += 1;
        #[cfg(any(test, feature = "test-support"))]
        observe_terminal_cache_pass(&config);
        let _guard = guard;
        // The task may have been restarted, and even finished again, after this pass chose
        // it. Purge only while it is still in the run identified by `run_anchor` and that
        // run is still terminal; otherwise a newer run's output would be deleted under the
        // old run's eligibility.
        let Some(task) =
            terminal_cache_task(&store, &task_id, task_is_terminal_for_worktree_reclaim).filter(
                |current| {
                    current.started_at.unwrap_or(current.time_created) == run_anchor
                        && task_is_terminal_for_worktree_reclaim(current)
                },
            )
        else {
            return (CachePurgeAttempt::default(), candidate);
        };
        let attempt = purge_terminal_worktree_cache_attempt(
            store.as_ref(),
            &task,
            candidate.as_mut(),
            now,
            &config,
            mode,
            &self.processes,
        );
        #[cfg(any(test, feature = "test-support"))]
        observe_terminal_cache_purge(&task_id, TerminalCachePurgeStage::Finished);
        (attempt, candidate)
    }
}

#[derive(Default)]
pub struct CachePurgeAttempt {
    pub bytes: u64,
    #[cfg(any(test, feature = "test-support"))]
    removed: usize,
    pub retry: Option<crate::worktree_runtime::cache_timer::CachePurgeRetry>,
}

#[derive(Clone, Copy)]
pub enum TerminalCachePurgeMode {
    Scheduled,
    IdleSweep,
}

pub fn terminal_cache_sweep_due(
    task: &ManagerTaskRecord,
    now: i64,
    config: &crate::worktree::WorktreesConfig,
) -> bool {
    !worktree_manual_recovery_required(task)
        && crate::internal_docs::reclaim_hold(task.worktree_json.as_deref()).is_none()
        && config.inactive_timeout_ms > 0
        && task_is_terminal_for_worktree_reclaim(task)
        && now.saturating_sub(task.completed_at.unwrap_or(0).max(task.time_updated))
            >= TERMINAL_CACHE_IDLE_MS
}

pub fn terminal_cache_windows(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    now: i64,
    config: &crate::worktree::WorktreesConfig,
) -> (i64, i64) {
    let inactive = if task.public_state_token() != "interrupt"
        && config.inactive_timeout_ms > 0
        && worktree_resume_retention_active(store, task, now, config.review_grace_ms)
    {
        PARKED_BUILD_OUTPUT_GRACE_MS
    } else {
        config.inactive_timeout_ms
    };
    (inactive, config.review_grace_ms)
}

/// A completed current-run declaration no longer needs warm build output for review. Scheduled
/// cleanup without a declaration keeps the existing review grace; the idle-output sweep is separate.
pub fn terminal_worktree_cache_purge_due_in_store(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    now: i64,
    config: &crate::worktree::WorktreesConfig,
) -> bool {
    if store
        .is_task_paused(&task.background_task_id)
        .unwrap_or(true)
    {
        return false;
    }
    if worktree_manual_recovery_required(task)
        || crate::internal_docs::reclaim_hold(task.worktree_json.as_deref()).is_some()
    {
        return false;
    }
    if !task_is_terminal_for_worktree_reclaim(task) || config.inactive_timeout_ms <= 0 {
        return false;
    }
    if task.task_state.as_deref() == Some("completed") {
        let anchor = task.started_at.unwrap_or(task.time_created);
        let Ok(results) = store.list_task_result_declarations(&task.background_task_id) else {
            return false;
        };
        if results.iter().any(|result| {
            result.snapshotted_at >= anchor
                && result
                    .result_text
                    .as_deref()
                    .and_then(crate::finalization_contract::declaration_value)
                    .is_some()
        }) {
            return true;
        }
    }
    terminal_worktree_cache_purge_due(store, task, now, config)
}

pub fn terminal_worktree_cache_purge_due(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    now: i64,
    config: &crate::worktree::WorktreesConfig,
) -> bool {
    // Scheduled cleanup preserves the grace period for recovering an interrupted run. The
    // separate idle-output sweep may delete cached build output sooner, but keeps the worktree.
    if task.public_state_token() == "interrupt" {
        return worktree_reclaim_due(
            store,
            task,
            now,
            config.inactive_timeout_ms,
            config.review_grace_ms,
        );
    }
    let (inactive, review) = terminal_cache_windows(store, task, now, config);
    let window = if task.task_state.as_deref() == Some("completed") {
        review
    } else {
        inactive
    };
    task_is_terminal_for_worktree_reclaim(task)
        && inactive > 0
        && (interrupted_attempt_carried(store, task)
            || now.saturating_sub(task.completed_at.unwrap_or(0).max(task.time_updated)) >= window)
}

#[cfg(any(test, feature = "test-support"))]
/// Return the number of removed roots so tests do not mistake a zero free-space delta for a skip.
pub fn purge_terminal_worktree_caches_for_task(
    store: &AlfonsoCoreStore,
    task_id: &str,
    sweep_candidate: Option<&mut crate::disk_truth::DiskTruthCandidate>,
    now: i64,
    config: &crate::worktree::WorktreesConfig,
) -> u64 {
    let Some(task) = terminal_cache_task(store, task_id, task_is_terminal_for_worktree_reclaim)
    else {
        return 0;
    };
    purge_terminal_worktree_cache_attempt(
        store,
        &task,
        sweep_candidate,
        now,
        config,
        TerminalCachePurgeMode::Scheduled,
        &crate::worktree_runtime::activity::ProcessSnapshot::new(),
    )
    .removed as u64
}

/// Delete one finished task's build output. `processes` is the calling pass's shared process
/// sample. The checks here are cheap per checkout: one git process discovers the output, and
/// no walk of its contents decides whether it is in use. A terminal task past its retention
/// window is evidence enough when no process works in its checkout and the modification times
/// of its Cargo target directories and their `debug` folders (a few `stat` calls, see
/// `activity::RECENT_BUILD_MS`) show no write in the last 15 minutes.
fn purge_terminal_worktree_cache_attempt(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    sweep_candidate: Option<&mut crate::disk_truth::DiskTruthCandidate>,
    now: i64,
    config: &crate::worktree::WorktreesConfig,
    mode: TerminalCachePurgeMode,
    processes: &crate::worktree_runtime::activity::ProcessSnapshot,
) -> CachePurgeAttempt {
    use crate::worktree_runtime::{activity, cache_scan, cache_timer::CachePurgeRetry};
    let task_id = task.background_task_id.as_str();
    let worktree = parse_worktree(task);
    let task_path = worktree
        .as_ref()
        .map(|worktree| worktree.path.as_str())
        .unwrap_or_default();
    let skipped = |stage, reason, detail: &str| {
        crate::worktree_runtime::cache_diagnostics::record(
            task_id,
            Path::new(task_path),
            stage,
            reason,
            detail,
        );
        CachePurgeAttempt::default()
    };
    if store.is_task_paused(task_id).unwrap_or(true) {
        return skipped(
            "eligibility",
            "owner_paused",
            "the owner retains this worker's checkout and build output",
        );
    }
    if let Some(candidate) = sweep_candidate.as_deref() {
        if crate::disk_truth::revalidate_candidate(candidate).is_err() {
            return skipped(
                "candidate",
                "candidate_changed",
                "disk witness revalidation failed",
            );
        }
    }
    if worktree_manual_recovery_required(task) {
        return skipped(
            "eligibility",
            "manual_recovery",
            "manual recovery retains build output",
        );
    }
    if crate::internal_docs::reclaim_hold(task.worktree_json.as_deref()).is_some() {
        return skipped(
            "eligibility",
            "uncarried_files",
            "uncarried files retain the checkout and its build output",
        );
    }
    let include_dependencies = matches!(mode, TerminalCachePurgeMode::IdleSweep)
        && terminal_cache_sweep_due(task, now, config);
    if !include_dependencies
        && !terminal_worktree_cache_purge_due_in_store(store, task, now, config)
    {
        return skipped(
            "eligibility",
            "not_due",
            "task is not terminal or its retention window is open",
        );
    }
    let Some(worktree) = worktree.as_ref() else {
        return skipped("ownership", "worktree_unavailable", "no parseable worktree");
    };
    if finalized_git_free_husk(store, task, Path::new(&worktree.path)) {
        return CachePurgeAttempt::default();
    }
    if let Some(candidate) = sweep_candidate.as_deref() {
        if !crate::worktree_reclaim::task_pointer_matches_candidate(candidate, worktree)
            .unwrap_or(false)
        {
            return skipped(
                "ownership",
                "pointer_mismatch",
                "recorded path does not match disk candidate",
            );
        }
    }
    if worktree_path_held_by_live_pool_slot(store, worktree) {
        return skipped(
            "ownership",
            "pool_hold",
            "live pool slot or unavailable pool lookup",
        );
    }
    // Scheduled completion cleanup has no enumerated candidate. Construct one from the configured
    // containers, never from the task's pointer alone: a corrupt pointer must not delete a parent.
    let owned_candidate = if sweep_candidate.is_none() {
        let root = config
            .root
            .as_deref()
            .filter(|root| *root != "auto")
            .map(PathBuf::from)
            .unwrap_or_else(crate::worktree::default_worktree_root);
        crate::disk_truth::recorded_cache_candidate(
            &root,
            &config
                .reclaim_nested_containers
                .iter()
                .map(PathBuf::from)
                .collect::<Vec<_>>(),
            task_id,
            Path::new(&worktree.path),
        )
        .ok()
    } else {
        None
    };
    let Some(candidate) = sweep_candidate.as_deref().or(owned_candidate.as_ref()) else {
        return skipped(
            "ownership",
            "outside_container",
            "recorded checkout is not an owned cache candidate",
        );
    };
    if crate::disk_truth::revalidate_candidate_identity(candidate).is_err() {
        return skipped(
            "identity",
            "identity_changed",
            "candidate identity revalidation failed",
        );
    }
    // Taken before the scan, so anything written while git lists the checkout shows up as a
    // changed fingerprint on the next pass.
    let scan = cache_scan::Fingerprint::new(task, &worktree.path, include_dependencies);
    if scan.was_clean(task_id) {
        return skipped(
            "selection",
            "unchanged_since_clean_scan",
            "an earlier scan found no build output and nothing has changed since",
        );
    }
    if let Some(retry) =
        activity::cache_activity_before_discovery(task_id, Path::new(task_path), now, processes)
    {
        return CachePurgeAttempt {
            retry: Some(retry),
            ..Default::default()
        };
    }
    let Some(cache_directories) =
        crate::worktree::terminal_worktree_cache_directories_for_task(worktree, task_id)
    else {
        // Git could not list the checkout; that is no evidence it is clean, so try again next pass.
        return CachePurgeAttempt::default();
    };
    // The task can still be revived, so only output a revival gets back by itself is removed.
    let mut cache_directories =
        crate::worktree::revival_restored_build_output(&worktree.path, cache_directories);
    if !include_dependencies {
        // A finished checkout can seed a clone until its dependency trees age out.
        cache_directories.retain(|(name, _)| !crate::worktree::is_dependency_cache(name));
    }
    let seedable = crate::worktree::rust_seed::enabled(&worktree.repo_root, config, store);
    if cache_directories.is_empty() {
        if !seedable {
            crate::worktree::rust_seed::remove_disabled_seed(worktree);
        }
        scan.record_clean(task_id);
        return skipped(
            "selection",
            "no_disposable_output",
            "no ignored untracked local cache roots",
        );
    }
    if let Some(retry) = activity::cache_activity_after_discovery(
        task_id,
        Path::new(task_path),
        now,
        &cache_directories,
    ) {
        return CachePurgeAttempt {
            retry: Some(retry),
            ..Default::default()
        };
    }
    let cache_names = cache_directories
        .iter()
        .filter_map(|(name, _)| {
            (!crate::worktree::is_dependency_cache(name)).then_some(name.as_str())
        })
        .collect::<HashSet<_>>();
    let Ok(mut value) =
        serde_json::from_str::<Value>(task.worktree_json.as_deref().unwrap_or("null"))
    else {
        return skipped(
            "claim",
            "invalid_metadata",
            "cannot decode recorded worktree JSON",
        );
    };
    // When claiming output for deletion, change only the hydration fields.
    // Keep cleanup intent, preserved tips and unrelated metadata intact; the
    // compare-and-swap still rejects a task version changed by another writer.
    value["hydratedPaths"] = json!(worktree
        .hydrated_paths
        .iter()
        .filter(|path| !cache_names.contains(path.as_str()))
        .collect::<Vec<_>>());
    let worktree_json = value.to_string();
    let (inactive, review) = match mode {
        TerminalCachePurgeMode::IdleSweep
            if !terminal_worktree_cache_purge_due_in_store(store, task, now, config) =>
        {
            (TERMINAL_CACHE_IDLE_MS, TERMINAL_CACHE_IDLE_MS)
        }
        TerminalCachePurgeMode::Scheduled | TerminalCachePurgeMode::IdleSweep => {
            let (inactive, review) = terminal_cache_windows(store, task, now, config);
            let review = if task.task_state.as_deref() == Some("completed")
                && terminal_worktree_cache_purge_due_in_store(store, task, now, config)
            {
                0
            } else {
                review
            };
            (inactive, review)
        }
    };
    #[cfg(any(test, feature = "test-support"))]
    observe_terminal_cache_purge(task_id, TerminalCachePurgeStage::BeforeClaim);
    let claimed_version = match store.claim_terminal_worktree_cache_purge(
        task_id,
        &worktree_json,
        task.worktree_version,
        task.started_at,
        inactive,
        review,
        interrupted_attempt_carried(store, task),
        now,
    ) {
        Ok(WorktreeCasOutcome::Applied { new_version }) => new_version,
        Ok(WorktreeCasOutcome::Lost { .. }) | Err(_) => {
            return skipped(
                "claim",
                "claim_cas_lost",
                "cache claim lost its version fence or store failed",
            )
        }
    };
    #[cfg(any(test, feature = "test-support"))]
    observe_terminal_cache_purge(task_id, TerminalCachePurgeStage::AfterClaim);
    if crate::disk_truth::revalidate_candidate_identity(candidate).is_err() {
        return skipped(
            "identity",
            "identity_changed",
            "identity changed after cache claim",
        );
    }
    // The operation guard excludes prompt/retry readiness through the terminal-to-running claim.
    // Recheck the generation as well, so an external lifecycle writer cannot use a stale claim.
    if !store
        .worktree_cache_claimed_task(task, claimed_version)
        .ok()
        .flatten()
        .as_ref()
        .is_some_and(task_is_terminal_for_worktree_reclaim)
    {
        return skipped(
            "claim",
            "generation_changed",
            "task changed after cache claim",
        );
    }
    // Declared completion artifacts inside the doomed directories are copied out first; a
    // directory whose declared artifacts could not be copied is kept for a later pass.
    let preservation = crate::artifact_preservation::preserve_for_task_before_removal(
        store,
        task_id,
        &worktree.path,
        &cache_directories,
        now,
    );
    for name in &preservation.retain {
        crate::worktree_runtime::cache_diagnostics::record(
            task_id,
            &Path::new(&worktree.path).join(name),
            "artifacts",
            "artifact_preservation_failed",
            "declared artifact could not be copied out",
        );
    }
    let cache_directories = cache_directories
        .into_iter()
        .filter(|(name, _)| !preservation.retain.contains(name))
        .collect::<Vec<_>>();
    let result = crate::worktree::rust_seed::purge_with_package_sets(
        worktree,
        task_id,
        task.completed_at.unwrap_or(task.time_updated),
        &cache_directories,
        seedable,
        config,
    );
    for (name, bytes) in &result.deletions {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] INFO: idle worktree build output removed task_id={task_id} path={}/{name} bytes={bytes} ({} approximate free-space increase)",
            worktree.path,
            crate::worktree::human_bytes(*bytes)
        );
    }
    for error in &result.errors {
        crate::worktree_runtime::cache_diagnostics::record(
            task_id,
            Path::new(&worktree.path),
            "deletion",
            "deletion_failed",
            error,
        );
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: idle worktree build output removal failed for {task_id}: {error}"
        );
    }
    if !result.deletions.is_empty() || !result.seed_notices.is_empty() {
        record_build_output_removal(store, task_id, claimed_version, &result, now);
        // Cache removal deletes immediate entries. Capture the new witness while the purge
        // still holds the worktree operation guard, so removal does not mistake our own
        // deletion for new worker activity. The re-witness keeps the original inode and
        // containment fence, and any later edit still fails full revalidation.
        if let Some(candidate) = sweep_candidate {
            let _ = crate::disk_truth::rewitness_candidate(candidate);
        }
    }
    CachePurgeAttempt {
        bytes: result.bytes_reclaimed,
        #[cfg(any(test, feature = "test-support"))]
        removed: result.deletions.len(),
        retry: result.retry.then_some(CachePurgeRetry::Backoff),
    }
}

/// One task's result from `remove_idle_build_output_read_only`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdleBuildOutputReport {
    pub task_id: String,
    pub worktree_path: String,
    /// Each removed (or, in a dry run, removable) directory and its reclaimable bytes.
    pub entries: Vec<(String, u64)>,
    pub errors: Vec<String>,
}

/// Apply the idle-worktree build-output rule once from outside the core process, against a
/// store opened read-only. The running core holds the store's single-writer lease, so this cannot
/// make the purge claim or write the `work show` record; it uses the same selection (the
/// terminal-task retention window, the regenerable-path list and its git checks) and the same
/// deletion and byte accounting as the in-process pass, and prints the lines the core log would
/// carry. Because the row cannot be written, the worktree record still lists the removed
/// directories among the ones hydration copied in (`hydratedPaths`) and is not marked for
/// re-hydration; a revived task simply rebuilds the removed output.
/// Directories still owned by a pool row that is not consumed (a ready or filling slot) are never
/// touched. Each task's row is read again immediately before deletion so a task revived since the
/// listing is skipped.
pub fn remove_idle_build_output_read_only(
    store: &AlfonsoCoreStore,
    config: &crate::worktree::WorktreesConfig,
    now: i64,
    dry_run: bool,
) -> Result<Vec<IdleBuildOutputReport>, String> {
    let tasks = store
        .list_unfinalized_worktree_tasks()
        .map_err(|error| format!("list worktree tasks: {error}"))?;
    let mut reports = Vec::new();
    for task in tasks {
        if !terminal_worktree_cache_purge_due_in_store(store, &task, now, config) {
            continue;
        }
        let Some(worktree) = parse_worktree(&task) else {
            continue;
        };
        if worktree_path_held_by_live_pool_slot(store, &worktree)
            || !Path::new(&worktree.path).is_dir()
        {
            continue;
        }
        let root = config
            .root
            .as_deref()
            .filter(|root| *root != "auto")
            .map(PathBuf::from)
            .unwrap_or_else(crate::worktree::default_worktree_root);
        let Ok(candidate) = crate::disk_truth::recorded_cache_candidate(
            &root,
            &config
                .reclaim_nested_containers
                .iter()
                .map(PathBuf::from)
                .collect::<Vec<_>>(),
            &task.background_task_id,
            Path::new(&worktree.path),
        ) else {
            continue;
        };
        // The task can still be revived, so only output a revival gets back by itself is removed.
        let cache_directories = crate::worktree::revival_restored_build_output(
            &worktree.path,
            crate::worktree::terminal_worktree_cache_directories(&worktree),
        );
        if cache_directories.is_empty() {
            continue;
        }
        if crate::worktree_runtime::activity::skip_if_in_use(Path::new(&worktree.path), now) {
            continue;
        }
        let task_id = task.background_task_id.clone();
        let mut report = IdleBuildOutputReport {
            task_id: task_id.clone(),
            worktree_path: worktree.path.clone(),
            entries: Vec::new(),
            errors: Vec::new(),
        };
        if dry_run {
            for (name, path) in &cache_directories {
                match crate::worktree::directory_reclaimable_bytes(path) {
                    Ok(bytes) => report.entries.push((name.clone(), bytes)),
                    Err(error) => report.errors.push(format!("{}: {error}", path.display())),
                }
            }
            reports.push(report);
            continue;
        }
        let still_due = store
            .get_task(&task_id)
            .ok()
            .flatten()
            .is_some_and(|fresh| {
                fresh.worktree_version == task.worktree_version
                    && fresh.started_at == task.started_at
                    && terminal_worktree_cache_purge_due_in_store(store, &fresh, now, config)
            });
        if !still_due {
            continue;
        }
        if crate::disk_truth::revalidate_candidate_identity(&candidate).is_err() {
            continue;
        }
        let preservation = crate::artifact_preservation::preserve_for_task_before_removal(
            store,
            &task_id,
            &worktree.path,
            &cache_directories,
            now,
        );
        let cache_directories = cache_directories
            .into_iter()
            .filter(|(name, _)| !preservation.retain.contains(name))
            .collect::<Vec<_>>();
        let seedable = crate::worktree::rust_seed::enabled(&worktree.repo_root, config, store);
        let result = crate::worktree::rust_seed::purge_with_package_sets(
            &worktree,
            &task_id,
            task.completed_at.unwrap_or(task.time_updated),
            &cache_directories,
            seedable,
            config,
        );
        for (name, bytes) in &result.deletions {
            println!(
                "[{PREFRONTAL_MODULE_ID}] INFO: idle worktree build output removed task_id={task_id} path={}/{name} bytes={bytes} ({} approximate free-space increase)",
                worktree.path,
                crate::worktree::human_bytes(*bytes)
            );
        }
        report.entries = result.deletions;
        report.errors = result.errors;
        reports.push(report);
    }
    Ok(reports)
}

/// Write what the idle-worktree pass removed onto the task's worktree record, so `work show`
/// reports it. The write is guarded by the version the purge claim produced: when a revival or
/// cleanup wrote the row in between, that newer state wins and only the log line remains.
fn record_build_output_removal(
    store: &AlfonsoCoreStore,
    task_id: &str,
    claimed_version: i64,
    result: &crate::worktree::WorktreeCachePurgeResult,
    now: i64,
) {
    let Ok(Some(task)) = store.worktree_cache_task(task_id) else {
        return;
    };
    if task.worktree_version != claimed_version {
        return;
    }
    let Some(mut worktree) = parse_worktree(&task) else {
        return;
    };
    for notice in &result.seed_notices {
        if !worktree.hydration_errors.contains(notice) {
            worktree.hydration_errors.push(notice.clone());
        }
    }
    if !result.deletions.is_empty() {
        worktree.build_output_removed = Some(crate::worktree::BuildOutputRemoval {
            removed_at: now,
            bytes: result.bytes_reclaimed,
            entries: result
                .deletions
                .iter()
                .map(|(path, bytes)| crate::worktree::BuildOutputRemovalEntry {
                    path: path.clone(),
                    bytes: *bytes,
                })
                .collect(),
        });
    }
    let Ok(mut value) =
        serde_json::from_str::<Value>(task.worktree_json.as_deref().unwrap_or("null"))
    else {
        return;
    };
    value["hydrationErrors"] = json!(worktree.hydration_errors);
    value["buildOutputRemoved"] = json!(worktree.build_output_removed);
    let removed_dependencies = result
        .deletions
        .iter()
        .filter_map(|(name, _)| crate::worktree::is_dependency_cache(name).then_some(name.as_str()))
        .collect::<HashSet<_>>();
    if !removed_dependencies.is_empty() {
        worktree
            .hydrated_paths
            .retain(|path| !removed_dependencies.contains(path.as_str()));
        value["hydratedPaths"] = json!(worktree.hydrated_paths);
        value["hydrationPending"] = json!(true);
    }
    let worktree_json = value.to_string();
    if !matches!(
        store.set_worktree(task_id, &worktree_json, claimed_version, now),
        Ok(WorktreeCasOutcome::Applied { .. })
    ) {
        crate::worktree_runtime::cache_diagnostics::record(
            task_id,
            Path::new(&worktree.path),
            "record",
            "result_cas_lost",
            "could not persist cache removal result",
        );
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: could not record the build output removed from {task_id}"
        );
    } else {
        prefrontal_core::write_ledger::credit(
            prefrontal_core::write_ledger::Domain::BuildOutputPurge,
            task_id,
            worktree_json.len() as u64,
            0,
        );
    }
}

#[cfg(any(test, feature = "test-support"))]
type TerminalCachePassHook = Arc<dyn Fn() + Send + Sync>;
#[cfg(any(test, feature = "test-support"))]
pub static TERMINAL_CACHE_PASS_HOOKS: std::sync::LazyLock<
    Mutex<HashMap<String, TerminalCachePassHook>>,
> = std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(any(test, feature = "test-support"))]
fn observe_terminal_cache_pass(config: &crate::worktree::WorktreesConfig) {
    let hook = config
        .root
        .as_ref()
        .and_then(|root| TERMINAL_CACHE_PASS_HOOKS.lock().unwrap().get(root).cloned());
    if let Some(hook) = hook {
        hook();
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TerminalCachePurgeStage {
    BeforeClaim,
    AfterClaim,
    Finished,
}

#[cfg(any(test, feature = "test-support"))]
type TerminalCachePurgeHook = Arc<dyn Fn(TerminalCachePurgeStage) + Send + Sync>;
#[cfg(any(test, feature = "test-support"))]
pub static TERMINAL_CACHE_PURGE_HOOKS: std::sync::LazyLock<
    Mutex<HashMap<String, TerminalCachePurgeHook>>,
> = std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(any(test, feature = "test-support"))]
fn observe_terminal_cache_purge(task_id: &str, stage: TerminalCachePurgeStage) {
    let hook = TERMINAL_CACHE_PURGE_HOOKS
        .lock()
        .unwrap()
        .get(task_id)
        .cloned();
    if let Some(hook) = hook {
        hook(stage);
    }
}
