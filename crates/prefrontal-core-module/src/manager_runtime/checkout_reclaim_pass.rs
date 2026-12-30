use super::{worktree_timing, ManagerRuntime, WorktreeReclaimTickTelemetry, PREFRONTAL_MODULE_ID};
#[cfg(any(test, feature = "test-support"))]
use crate::worktree_runtime::janitor::run_artifact_prune_pass;
use prefrontal_base::checkouts::reclaim::{
    WorktreeReclaimWindow, WORKTREE_MARKER_PRUNE_INTERVAL_MS, WORKTREE_RECLAIM_INTERVAL_MS,
};
use prefrontal_base::checkouts::remove::QueuedDiskRemoval;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

impl ManagerRuntime {
    pub async fn worktree_runtime_sweep_evidence_candidates(
        &self,
        candidates: Vec<crate::disk_truth::EvidenceWorktreeCandidate>,
        now: i64,
    ) -> usize {
        self.checkouts
            .sweep_evidence_candidates(candidates, now)
            .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn worktree_runtime_run_worktree_reclaim(
        &self,
        now: i64,
    ) -> WorktreeReclaimTickTelemetry {
        let config = self
            .core_ctx
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .clone();
        self.worktree_runtime_prune_container_markers(now, config)
            .await;
        if self
            .artifact_prune_schedule
            .claim_artifact_pass(now, WORKTREE_RECLAIM_INTERVAL_MS)
        {
            run_artifact_prune_pass(
                self.store.clone(),
                self.artifact_prune_schedule.clone(),
                self.core_ctx.project_root.clone(),
                now,
                WORKTREE_MARKER_PRUNE_INTERVAL_MS,
            )
            .await;
        }
        self.worktree_runtime_reclaim_with_project_io(now).await
    }

    pub(super) async fn worktree_runtime_prune_container_markers(
        &self,
        now: i64,
        config: crate::worktree::WorktreesConfig,
    ) {
        use crate::worktree_runtime::janitor::project_io;
        use prefrontal_base::checkouts::reclaim::WORKTREE_MARKER_PRUNE_CHUNK;
        use prefrontal_base::checkouts::remove::worktree_removal_permits;
        let schedule = &self.artifact_prune_schedule;
        if !schedule.markers_due(now, WORKTREE_MARKER_PRUNE_INTERVAL_MS) {
            return;
        }
        let Ok(slot) = worktree_removal_permits().try_acquire_owned() else {
            return;
        };
        schedule.record_marker_prune_start(now);
        let root = config
            .root
            .as_deref()
            .filter(|root| *root != "auto")
            .map_or_else(crate::worktree::default_worktree_root, PathBuf::from);
        let nested = config
            .reclaim_nested_containers
            .iter()
            .map(PathBuf::from)
            .collect::<Vec<_>>();
        let store = Arc::clone(&self.store);
        let _step = worktree_timing::Step::enter("worktree_prune_markers");
        if let Err(error) = tokio::task::spawn_blocking(project_io::wrap_blocking(move || {
            let _slot = slot;
            worktree_timing::blocking("worktree_prune_markers", || {
                crate::worktree_runtime::janitor::prune_container_markers(
                    store.as_ref(),
                    &root,
                    &nested,
                    now,
                    WORKTREE_MARKER_PRUNE_CHUNK,
                );
            });
        }))
        .await
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: container marker pruning worker failed: {error}"
            );
        }
    }

    pub(super) async fn worktree_runtime_reclaim_with_project_io(
        &self,
        now: i64,
    ) -> WorktreeReclaimTickTelemetry {
        use crate::worktree_runtime::janitor::{self, project_io};
        use prefrontal_base::checkouts::log::log_reclaim_sweep_diagnostics;
        use prefrontal_base::checkouts::pool::{
            append_terminal_pool_reclaim_candidates, PoolPathSnapshot,
        };
        use prefrontal_base::checkouts::reclaim::{
            enumerate_reclaim_sweep, prefilter_disk_reclaim_candidate,
        };
        #[cfg(any(test, feature = "test-support"))]
        use prefrontal_base::checkouts::reclaim::{
            inject_post_cache_purge_edit, inject_post_witness_transient_entry,
        };
        use prefrontal_base::checkouts::remove::worktree_removal_permits;
        use std::sync::atomic::Ordering;
        worktree_timing::measure_async(
            "worktree_reclaim_notices",
            self.checkouts.send_reclaim_notices(self),
        )
        .await;
        let mut telemetry = WorktreeReclaimTickTelemetry::default();
        let last = self.last_worktree_reclaim_at.load(Ordering::Relaxed);
        if now.saturating_sub(last) < WORKTREE_RECLAIM_INTERVAL_MS {
            return telemetry;
        }
        self.last_worktree_reclaim_at.store(now, Ordering::Relaxed);

        worktree_timing::measure_async(
            "worktree_preservation_revalidation",
            self.checkouts.reconcile_preservation_failures(self),
        )
        .await;

        let config = self
            .core_ctx
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .clone();
        let timeout = config.inactive_timeout_ms;
        let review_grace_ms = config.review_grace_ms;
        let marker_root = config
            .root
            .as_deref()
            .filter(|root| *root != "auto")
            .map_or_else(crate::worktree::default_worktree_root, PathBuf::from);
        // Orphan pool removal still competes for the removal slot. The separate project
        // artifact pass must not hold that slot while opening a user folder.
        let nested_markers = config
            .reclaim_nested_containers
            .iter()
            .map(PathBuf::from)
            .collect::<Vec<_>>();
        let artifact_schedule = Arc::clone(&self.artifact_prune_schedule);
        let pool_slot = if artifact_schedule.pool_due(now, WORKTREE_MARKER_PRUNE_INTERVAL_MS) {
            worktree_removal_permits().try_acquire_owned().ok()
        } else {
            None
        };
        if let Some(slot) = pool_slot {
            artifact_schedule.record_pool_prune_start(now);
            let pool_store = Arc::clone(&self.store);
            let pool_config = config.clone();
            let _step = worktree_timing::Step::enter("worktree_prune_pool_artifacts");
            if let Err(error) = tokio::task::spawn_blocking(project_io::wrap_blocking(move || {
                let _slot = slot;
                worktree_timing::blocking("worktree_prune_pool_artifacts", || {
                    janitor::prune_pool_and_seed_artifacts(
                        pool_store.as_ref(),
                        &pool_config,
                        &marker_root,
                        &nested_markers,
                        now,
                    );
                });
            }))
            .await
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: pool artifact pruning worker failed: {error}"
                );
            }
        }

        // Finalize/discard cleanup remains row-driven because it owns branch deletion. The
        // inactivity backstop below is disk-driven and only removes directories, keeping branches.
        // Already-cleaned rows are excluded in SQL so this pass never loads their launch payloads.
        // Both legs read Git's worktree registrations from one listing per repository per pass.
        // The listings are shared with the blocking-pool closures that run those Git listings.
        let registrations = Arc::new(Mutex::new(
            crate::worktree_reclaim::RegistrationListings::default(),
        ));
        self.checkouts
            .retry_finalized_worktree_removals(
                self,
                now,
                timeout,
                review_grace_ms,
                Arc::clone(&registrations),
            )
            .await;
        crate::worktree_runtime::janitor::admit_closed_older_executions(&self.work, self, now)
            .await;
        let configured_root = config.root.clone();
        let nested = config
            .reclaim_nested_containers
            .iter()
            .map(PathBuf::from)
            .collect::<Vec<_>>();
        let evidence_started = Instant::now();
        let reclaim_store = Arc::clone(&self.store);
        // The default is only needed to identify the never-created production
        // container. In tests it is forbidden even to resolve that container;
        // require the configured fence and use a scratch-only comparison path.
        let default_root =
            if let Some(scratch) = crate::test_paths::scratch_path("unused-worktree-default") {
                if matches!(configured_root.as_deref(), None | Some("auto")) {
                    crate::worktree::default_worktree_root();
                }
                scratch
            } else {
                crate::worktree::default_worktree_root()
            };
        let enumeration_step = worktree_timing::Step::enter("worktree_disk_enumeration");
        let report = match tokio::task::spawn_blocking(project_io::wrap_blocking(move || {
            worktree_timing::blocking("worktree_disk_enumeration", || {
                let mut report = enumerate_reclaim_sweep(
                    configured_root.as_deref(),
                    default_root.clone(),
                    &nested,
                    now,
                );
                append_terminal_pool_reclaim_candidates(
                    reclaim_store.as_ref(),
                    configured_root
                        .as_deref()
                        .filter(|root| *root != "auto")
                        .map(Path::new)
                        .unwrap_or(&default_root),
                    &nested,
                    now,
                    &mut report,
                );
                report
            })
        }))
        .await
        {
            Ok(report) => report,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: disk-truth enumeration worker failed: {error}"
                );
                telemetry.evidence_reclaim_duration_ms = evidence_started
                    .elapsed()
                    .as_millis()
                    .min(u128::from(u64::MAX))
                    as u64;
                return telemetry;
            }
        };
        drop(enumeration_step);
        let crate::disk_truth::EnumerationReport {
            mut candidates,
            evidence_candidates,
            diagnostics,
        } = report;
        telemetry.evidence_reclaim_rows = self
            .checkouts
            .sweep_evidence_candidates(evidence_candidates, now)
            .await;
        telemetry.evidence_reclaim_duration_ms = evidence_started
            .elapsed()
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;
        let cache_started = Instant::now();
        telemetry.terminal_cache_purge_bytes = self
            .checkouts
            .purge_terminal_candidate_caches(&mut candidates, now)
            .await;
        telemetry.terminal_cache_purge_duration_ms = cache_started
            .elapsed()
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;

        log_reclaim_sweep_diagnostics(diagnostics, now);

        #[cfg(any(test, feature = "test-support"))]
        inject_post_cache_purge_edit(&candidates);
        #[cfg(any(test, feature = "test-support"))]
        inject_post_witness_transient_entry(&candidates);

        // One snapshot of the pool slot paths serves the first pool check of every candidate in
        // this pass. A queued removal reads the slot rows afresh before and after it claims the
        // teardown marker, and once more just before deleting.
        let pool_store = Arc::clone(&self.store);
        let pool_snapshot = Arc::new(
            worktree_timing::measure_async(
                "worktree_pool_snapshot",
                tokio::task::spawn_blocking(move || {
                    worktree_timing::blocking("worktree_pool_snapshot", || {
                        PoolPathSnapshot::load(pool_store.as_ref())
                    })
                }),
            )
            .await
            .unwrap_or_else(|error| {
                PoolPathSnapshot::failed(format!("pool snapshot worker failed: {error}"))
            }),
        );

        let _admission_step = worktree_timing::Step::enter("worktree_disk_admission");
        let mut special = Vec::new();
        for candidate in candidates {
            // An earlier pass already queued this checkout's removal and it is still waiting for
            // a removal slot or running. A second removal would only repeat its checks and then
            // find the task's operation slot busy, so skip the candidate until that one finishes.
            let Some(queued) = QueuedDiskRemoval::claim(&candidate) else {
                continue;
            };
            // The admission checks read task and pool rows, inspect the checkout on disk, may list
            // the repository's registrations with Git, and record retry state on disk, so they run
            // on the blocking pool rather than on the async workers.
            let prefilter_store = Arc::clone(&self.store);
            let prefilter_health = Arc::clone(self.checkouts.health());
            let prefilter_registrations = Arc::clone(&registrations);
            let prefilter_pool = Arc::clone(&pool_snapshot);
            let prepared = match tokio::task::spawn_blocking(project_io::wrap_blocking(move || {
                worktree_timing::blocking("worktree_disk_admission", || {
                    prefilter_disk_reclaim_candidate(
                        prefilter_store.as_ref(),
                        &prefilter_health,
                        &prefilter_registrations,
                        &prefilter_pool,
                        candidate,
                        now,
                        timeout,
                        review_grace_ms,
                    )
                })
            }))
            .await
            {
                Ok(Some(prepared)) => prepared,
                Ok(None) => continue,
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: disk-truth admission worker failed: {error}");
                    continue;
                }
            };
            if prepared.admission.special.is_some() {
                special.push((prepared, queued));
                continue;
            }
            self.checkouts
                .schedule_disk_worktree_removal(
                    self,
                    prepared,
                    queued,
                    WorktreeReclaimWindow {
                        now,
                        timeout,
                        review_grace_ms,
                    },
                )
                .await;
        }
        if !special.is_empty() {
            let limit = crate::worktree_runtime::reclaim_proof::SPECIAL_RECLAIMS_PER_PASS;
            special.sort_unstable_by(|a, b| a.0.candidate.path.cmp(&b.0.candidate.path));
            let offset = ((now / WORKTREE_RECLAIM_INTERVAL_MS) as usize).saturating_mul(limit)
                % special.len();
            special.rotate_left(offset);
            for (index, (prepared, queued)) in special.into_iter().enumerate() {
                if index < limit {
                    self.checkouts
                        .schedule_disk_worktree_removal(
                            self,
                            prepared,
                            queued,
                            WorktreeReclaimWindow {
                                now,
                                timeout,
                                review_grace_ms,
                            },
                        )
                        .await;
                } else {
                    prepared.retry_attempt.abandon();
                }
            }
        }
        telemetry
    }
}
