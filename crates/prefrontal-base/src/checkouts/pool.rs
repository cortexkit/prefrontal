//! Pool checkout ownership, retention, and recovery.

use super::host::CheckoutHost;
use super::reclaim::{
    task_is_terminal_for_worktree_reclaim, worktree_resume_retention_active,
    worktree_retained_for_task,
};
use super::Checkouts;
use crate::clock::now_ms;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_runtime::pool_ranking::PoolMaintenanceState;
use crate::worktree_runtime::timing as worktree_timing;
use prefrontal_core::manager::store::{
    ManagerStoreResult, ManagerTaskStore, WorktreePoolAdoptionOutcome, WorktreePoolCasOutcome,
    WorktreePoolRecord, WorktreePoolState,
};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

pub(super) struct PoolState {
    /// Background creation and hydration use one permit, preventing several expensive cache copies
    /// from running concurrently and competing with launch work.
    fill_lane: Arc<Semaphore>,
    /// Per-repository orphan-audit cadence and mutation triggers. This is process-local because every
    /// daemon boot intentionally audits once before switching to the ten-minute backstop.
    audits: Mutex<HashMap<String, PoolAuditState>>,
    /// Repository discovery and launch ranking shared by pool maintenance passes.
    maintenance: PoolMaintenanceState,
}

impl Default for PoolState {
    fn default() -> Self {
        Self {
            fill_lane: Arc::new(Semaphore::new(1)),
            audits: Mutex::default(),
            maintenance: PoolMaintenanceState::default(),
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct WorktreePoolTickTelemetry {
    pub discovery_duration_ms: u64,
    pub discovery_population: usize,
}

impl Checkouts {
    pub fn report_pool_audits(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("worktree.pool_audits", &self.pool.audits);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn pool_audit_state(&self) -> &Mutex<HashMap<String, PoolAuditState>> {
        &self.pool.audits
    }

    /// One authority snapshot per pass: an outage is not a root removal and must
    /// never turn into permission to adopt, refill, or delete worktrees.
    pub async fn pool_roots(&self) -> Option<HashMap<String, PoolRoot>> {
        let _step = worktree_timing::Step::enter("worktree_pool_roots");
        let consumer = self.projects.load();
        let Ok(Ok(snapshot)) = worktree_timing::measure_async(
            "worktree_registry",
            tokio::time::timeout(Duration::from_secs(3), consumer.enumerate()),
        )
        .await
        else {
            return None;
        };
        let mut roots = HashMap::new();
        for project in snapshot.projects {
            let scope = crate::projects_consumer::ProjectScope {
                roots: project.roots.clone(),
                root_records: project.root_records.clone(),
                ..Default::default()
            };
            worktree_timing::measure("worktree_root_policy", || {
                crate::task_lifecycle::launch_admission::remember_root_approval_policy(
                    &self.store,
                    &project.project_id,
                    &scope,
                    now_ms(),
                )
            })
            .ok()?;
            let paths = project
                .root_records
                .as_ref()
                .map(|records| {
                    records
                        .iter()
                        .map(|record| record.root.clone())
                        .collect::<Vec<_>>()
                })
                .unwrap_or(project.roots);
            for root in paths {
                let _folder = crate::worktree_runtime::janitor::project_io::enter(&root);
                let gated = worktree_timing::measure("worktree_root_policy", || {
                    crate::task_lifecycle::launch_admission::root_admission_is_sticky(
                        &self.store,
                        &root,
                        Some(&project.project_id),
                    )
                })
                .ok()?;
                let record = project
                    .root_records
                    .as_ref()
                    .and_then(|records| records.iter().find(|record| record.root == root));
                // Single-root projects keep launch admission's approval exemption;
                // explicit revocation still drains a pool. Multi-root and formerly
                // multi-root projects require the complete bound approval record.
                let binding = record
                    .filter(|record| {
                        record.identity == Some(crate::projects_consumer::RootIdentity::Bound)
                            && record
                                .registration_epoch
                                .as_ref()
                                .is_some_and(|epoch| !epoch.is_empty())
                            && if gated {
                                record.has_bound_approval()
                            } else {
                                record
                                    .approval
                                    .as_ref()
                                    .is_none_or(|approval| approval.state == "approved")
                            }
                    })
                    .and_then(|record| {
                        let (common_dir, incarnation) =
                            worktree_timing::measure("worktree_root_identity", || {
                                crate::task_lifecycle::launch_admission::read_checkout_identity(
                                    &root,
                                )
                            })
                            .ok()?;
                        (Some(&incarnation) == record.incarnation.as_ref()).then(|| {
                            crate::projects_consumer::ExecutionBinding {
                                project_id: project.project_id.clone(),
                                root: root.clone(),
                                incarnation,
                                registration_epoch: record.registration_epoch.clone().unwrap(),
                                common_dir,
                            }
                        })
                    });
                let eligible = binding.is_some() || (!gated && project.root_records.is_none());
                let owner = PoolRoot {
                    project_id: project.project_id.clone(),
                    root: root.clone(),
                    binding,
                    eligible,
                };
                if roots.insert(root, owner).is_some() {
                    // Conflicting project owners cannot share a repository pool.
                    return None;
                }
            }
        }
        Some(roots)
    }

    /// The hung-guard escalation clock starts when the acquire CLAIMED the slot (the
    /// claim CAS stamps last_verified_at), never when the slot was first created: an
    /// hours-old ready slot is claimed with a fresh clock. Anchoring on created_at
    /// judged live sub-second-old acquires as hung and rip their claims mid-git-
    /// conversion when an hours-old ready slot has just been claimed.
    fn pool_escalation_anchor(row: &WorktreePoolRecord) -> i64 {
        row.last_verified_at.unwrap_or(row.created_at)
    }

    pub async fn recover_worktree_pool_rows(&self, host: &dyn CheckoutHost, now: i64) {
        use crate::checkouts::pool::{
            pool_recovery_can_forward_adopt, pool_slot_checkout_is_current, pool_slot_matches_task,
            PoolAcquireIntent, PoolRecoveryClassification, POOL_GUARD_ESCALATION_MS,
        };
        let _step = worktree_timing::Step::enter("worktree_pool_recovery");
        let rows = worktree_timing::measure("worktree_pool_rows", || {
            self.store
                .list_worktree_pool_slots(None)
                .unwrap_or_default()
        });
        let mut roots = None;
        for row in rows {
            if !matches!(
                row.state,
                WorktreePoolState::Acquiring | WorktreePoolState::QuarantinedPendingGuard
            ) {
                continue;
            }
            let claim_live = self.slots.pool_claim_live(row.pool_id);
            // The escalation clock starts when the ACQUIRE claimed the slot, not when the
            // slot was first created: the claim CAS stamps last_verified_at. Anchoring on
            // created_at would judge a just-claimed but hours-old ready slot as
            // instantly hung and rip the claim out from under a live sub-second
            // git conversion.
            if claim_live
                && now.saturating_sub(Self::pool_escalation_anchor(&row)) < POOL_GUARD_ESCALATION_MS
            {
                continue;
            }
            if roots.is_none() {
                roots = self.pool_roots().await;
            }
            let Some(roots) = &roots else {
                return;
            };
            // A launch may have moved the slot while recovery waited for the registry.
            if !pool_slot_checkout_is_current(&row)
                || !self
                    .store
                    .get_worktree_pool_slot(row.pool_id)
                    .is_ok_and(|current| {
                        current.is_some_and(|current| current.row_version == row.row_version)
                    })
            {
                continue;
            }
            if claim_live && row.state == WorktreePoolState::Acquiring {
                // Drop the live-launch marker before publishing the pending-guard state. The delayed
                // launch can only lose its next database update; it cannot become a second filesystem
                // owner while its task and slot locks are still held.
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] pool slot {} acquire exceeded the guard escalation window; revoking the live claim",
                    row.pool_id
                );
                self.slots.revoke_pool_claim(row.pool_id);
                let _ = self.store.transition_worktree_pool(
                    row.pool_id,
                    row.row_version,
                    WorktreePoolState::Acquiring,
                    WorktreePoolState::QuarantinedPendingGuard,
                    now,
                );
                continue;
            }
            let Some(intent_json) = row.acquire_intent_json.as_deref() else {
                let _ = self.store.transition_worktree_pool(
                    row.pool_id,
                    row.row_version,
                    row.state,
                    WorktreePoolState::Quarantined,
                    now,
                );
                continue;
            };
            let Ok(intent) = serde_json::from_str::<PoolAcquireIntent>(intent_json) else {
                let _ = self.store.transition_worktree_pool(
                    row.pool_id,
                    row.row_version,
                    row.state,
                    WorktreePoolState::Quarantined,
                    now,
                );
                continue;
            };
            // The database row and the saved transfer request must agree before recovery changes
            // anything. This rejects operator edits or partial writes rather than guessing which path
            // or branch should be treated as authoritative.
            if intent.expected_pool_branch != row.branch {
                let _ = self.store.transition_worktree_pool(
                    row.pool_id,
                    row.row_version,
                    row.state,
                    WorktreePoolState::Quarantined,
                    now,
                );
                continue;
            }
            let Some(_task_guard) = self
                .slots
                .claim(&intent.task_id, "pool acquisition recovery")
            else {
                continue;
            };
            let Some(slot_guard) = self.slots.claim_pool_slot(row.pool_id) else {
                continue;
            };
            let task_snapshot = match self.store.get_task(&intent.task_id) {
                Ok(Some(task)) => task,
                Ok(None) => {
                    let _ = self.store.transition_worktree_pool(
                        row.pool_id,
                        row.row_version,
                        row.state,
                        WorktreePoolState::Quarantined,
                        now,
                    );
                    continue;
                }
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] pool slot {} task read failed: {error}; deferring recovery",
                        row.pool_id
                    );
                    continue;
                }
            };
            let Some(planned_snapshot) = parse_worktree(&task_snapshot) else {
                let _ = self.store.transition_worktree_pool(
                    row.pool_id,
                    row.row_version,
                    row.state,
                    WorktreePoolState::Quarantined,
                    now,
                );
                continue;
            };
            if planned_snapshot.branch != intent.target_task_branch
                || planned_snapshot.checkout_sha() != intent.expected_base_sha
                || !roots.get(&row.repo_root).is_some_and(|owner| {
                    owner.eligible && pool_slot_matches_task(&row, &planned_snapshot, owner)
                })
            {
                let _ = self.store.transition_worktree_pool(
                    row.pool_id,
                    row.row_version,
                    row.state,
                    WorktreePoolState::Quarantined,
                    now,
                );
                continue;
            }
            let repo_root = row.repo_root.clone();
            let path = row.path.clone();
            let pool_branch = intent.expected_pool_branch.clone();
            let target_branch = intent.target_task_branch.clone();
            let expected_pool_sha = intent.expected_pool_sha.clone();
            let expected_base_sha = intent.expected_base_sha.clone();
            let _folder = crate::worktree_runtime::janitor::project_io::enter(&repo_root);
            let classification = tokio::task::spawn_blocking(move || {
                let _slot_guard = slot_guard;
                let pool_sha = crate::worktree::branch_head_sha(&repo_root, &pool_branch);
                let target_sha = crate::worktree::branch_head_sha(&repo_root, &target_branch);
                let pool_clean =
                    crate::worktree::pool_git_scope(&repo_root, &path, &expected_base_sha)
                        .ok()
                        .and_then(|_git| crate::worktree::read_worktree_dirty_status(&path))
                        .as_deref()
                        .is_some_and(str::is_empty);
                let pool_expected = pool_sha.as_deref() == Some(expected_pool_sha.as_str())
                    && crate::worktree::registered_worktree_on_branch_at(
                        &repo_root,
                        &path,
                        &pool_branch,
                        &expected_pool_sha,
                    )
                    && pool_clean;
                if pool_recovery_can_forward_adopt(
                    &repo_root,
                    &path,
                    &target_branch,
                    &expected_base_sha,
                ) {
                    return PoolRecoveryClassification::Forward;
                }
                if target_sha.is_some() {
                    return PoolRecoveryClassification::Quarantine;
                }
                if pool_expected {
                    return PoolRecoveryClassification::Unmutated;
                }
                if pool_sha.is_some()
                    && Path::new(&path).exists()
                    && crate::worktree::restore_pool_worktree(
                        &repo_root,
                        &path,
                        &pool_branch,
                        &expected_pool_sha,
                    )
                    .is_ok()
                {
                    PoolRecoveryClassification::Restored
                } else {
                    PoolRecoveryClassification::Quarantine
                }
            })
            .await
            .unwrap_or(PoolRecoveryClassification::Quarantine);
            match classification {
                PoolRecoveryClassification::Unmutated | PoolRecoveryClassification::Restored => {
                    if matches!(
                        self.store.transition_worktree_pool(
                            row.pool_id,
                            row.row_version,
                            row.state,
                            WorktreePoolState::Stale,
                            now,
                        ),
                        Ok(WorktreePoolCasOutcome::Applied { .. })
                    ) {
                        host.requeue_pool_task(&intent.task_id).await;
                    }
                }
                PoolRecoveryClassification::Forward => {
                    let planned = planned_snapshot;
                    let mut adopted = planned.clone();
                    adopted.path = row.path.clone();
                    adopted.branch = intent.target_task_branch.clone();
                    adopted.pending_create = false;
                    adopted.hydration_pending = true; // conversion skipped it; the requeued launch hydrates
                    adopted.hydrated_paths.clear();
                    adopted.hydration_errors.clear();
                    let Ok(adopted_json) = serde_json::to_string(&adopted) else {
                        continue;
                    };
                    let adoption = self.store.adopt_worktree_pool_slot(
                        &intent.task_id,
                        intent.task_worktree_version,
                        &planned.path,
                        &adopted_json,
                        row.pool_id,
                        row.row_version,
                        now,
                    );
                    if matches!(adoption, Ok(WorktreePoolAdoptionOutcome::Applied { .. })) {
                        self.mark_pool_audit_due(&row.repo_root);
                        host.requeue_pool_task(&intent.task_id).await;
                    } else {
                        let _ = self.store.transition_worktree_pool(
                            row.pool_id,
                            row.row_version,
                            row.state,
                            WorktreePoolState::Quarantined,
                            now,
                        );
                    }
                }
                PoolRecoveryClassification::Quarantine => {
                    let _ = self.store.transition_worktree_pool(
                        row.pool_id,
                        row.row_version,
                        row.state,
                        WorktreePoolState::Quarantined,
                        now,
                    );
                }
            }
        }
    }

    fn pool_project_repo_root(&self) -> Option<String> {
        self.pool
            .maintenance
            .project_repo_root
            .get_or_init(|| {
                let _folder = crate::worktree_runtime::janitor::project_io::enter(
                    &self.settings.project_root,
                );
                crate::worktree::repository_root(&self.settings.project_root.to_string_lossy()).ok()
            })
            .clone()
    }

    pub fn mark_pool_audit_due(&self, repo_root: &str) {
        self.pool
            .audits
            .lock()
            .expect("pool audit state poisoned")
            .entry(repo_root.to_string())
            .or_default()
            .audit_due = true;
    }

    fn claim_due_pool_audits(&self, repos: HashSet<String>, now: i64) -> Vec<String> {
        use crate::checkouts::pool::WORKTREE_POOL_AUDIT_INTERVAL_MS;
        let mut repos = repos.into_iter().collect::<Vec<_>>();
        repos.sort();
        let mut state = self.pool.audits.lock().expect("pool audit state poisoned");
        repos
            .into_iter()
            .filter(|repo_root| {
                let repo = state.entry(repo_root.clone()).or_default();
                let periodic_due = repo
                    .last_audit_at
                    .is_none_or(|last| now.saturating_sub(last) >= WORKTREE_POOL_AUDIT_INTERVAL_MS);
                if repo.audit_in_flight || (!repo.audit_due && !periodic_due) {
                    return false;
                }
                repo.audit_due = false;
                repo.audit_in_flight = true;
                true
            })
            .collect()
    }

    fn finish_pool_audit(&self, repo_root: &str, now: i64, remaining_orphans: Option<usize>) {
        let mut state = self.pool.audits.lock().expect("pool audit state poisoned");
        let repo = state.entry(repo_root.to_string()).or_default();
        repo.audit_in_flight = false;
        match remaining_orphans {
            Some(remaining) => {
                repo.last_audit_at = Some(now);
                repo.remaining_orphan_directories = remaining;
            }
            None => repo.audit_due = true,
        }
    }

    /// Pool directories the last audits could not remove, across every repository.
    fn known_pool_orphan_directory_total(&self) -> usize {
        self.pool
            .audits
            .lock()
            .expect("pool audit state poisoned")
            .values()
            .map(|state| state.remaining_orphan_directories)
            .sum()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn audit_pool_repository(
        &self,
        repo_root: String,
        cfg: crate::worktree::WorktreesConfig,
        manager_paths: Arc<HashSet<String>>,
        now: i64,
    ) -> Option<usize> {
        let roots = self.pool_roots().await?;
        let owner = roots.get(&repo_root).filter(|owner| owner.eligible)?;
        self.audit_pool_repository_with_authority(owner, cfg, manager_paths, now)
            .await
    }

    async fn audit_pool_repository_with_authority(
        &self,
        owner: &PoolRoot,
        cfg: crate::worktree::WorktreesConfig,
        manager_paths: Arc<HashSet<String>>,
        now: i64,
    ) -> Option<usize> {
        use crate::checkouts::pool::pool_slot_checkout_is_current;
        let repo_root = owner.root.clone();
        let repo_slots = match self.store.list_worktree_pool_slots(Some(&repo_root)) {
            Ok(slots) => slots,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worktree pool audit row enumeration failed for {repo_root}: {error}"
                );
                return None;
            }
        };
        if repo_slots
            .iter()
            .any(|row| !pool_slot_checkout_is_current(row))
        {
            return None;
        }
        let live = repo_slots
            .iter()
            .map(|row| row.branch.clone())
            .collect::<HashSet<_>>();
        // Prefixes from legacy rows or custom configuration can overlap. Every
        // root's durable pool paths are a deletion fence, not just this root's.
        let live_paths = self
            .store
            .list_worktree_pool_slots(None)
            .ok()?
            .iter()
            .map(|row| row.path.clone())
            .collect::<HashSet<_>>();
        let prefix = repo_slots
            .first()
            .and_then(|slot| Path::new(&slot.path).parent().map(Path::to_path_buf))
            .or_else(|| crate::worktree::pool_path_prefix(&cfg, &repo_root).ok())?;
        let (repo_for_audit, binding) = (repo_root.clone(), owner.binding.clone());
        let outcome = tokio::task::spawn_blocking(move || {
            crate::worktree_runtime::pool_audit::audit_artifacts(
                &repo_for_audit,
                binding.as_ref(),
                &prefix,
                &live,
                &live_paths,
                &manager_paths,
            )
        })
        .await;
        let (remaining_orphan_directories, failed_branches) = match outcome {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(error)) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worktree pool branch audit failed for {repo_root}: {error}"
                );
                return None;
            }
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worktree pool audit join failed for {repo_root}: {error}"
                );
                return None;
            }
        };
        for branch in failed_branches {
            let _ = self.store.record_worktree_pool_label_failure(
                &repo_root,
                &format!("failed to reconcile escaped pool label {branch}"),
                now,
            );
        }
        Some(remaining_orphan_directories)
    }

    async fn run_due_pool_audits(
        self: &Arc<Self>,
        host: &Arc<dyn CheckoutHost>,
        repos: HashSet<String>,
        cfg: &crate::worktree::WorktreesConfig,
        manager_paths: Arc<HashSet<String>>,
        now: i64,
    ) {
        use crate::checkouts::pool::POOL_AUDIT_CONCURRENCY;
        let due = self.claim_due_pool_audits(repos, now);
        if due.is_empty() {
            return;
        }
        // Revalidate once after row maintenance. An unavailable or conflicting
        // census, or an unapproved or missing root, leaves its audit due.
        let authority = self.pool_roots().await;
        let mut audits = tokio::task::JoinSet::new();
        for repo_root in due {
            let Some(owner) = authority
                .as_ref()
                .and_then(|roots| roots.get(&repo_root))
                .filter(|owner| owner.eligible)
                .cloned()
            else {
                self.finish_pool_audit(&repo_root, now, None);
                continue;
            };
            while audits.len() >= POOL_AUDIT_CONCURRENCY {
                if let Some(Err(error)) = audits.join_next().await {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] worktree pool audit task failed: {error}");
                }
            }
            let checkouts = Arc::clone(self);
            let host = Arc::clone(host);
            let config = cfg.clone();
            let paths = Arc::clone(&manager_paths);
            let folder = crate::worktree_runtime::janitor::project_io::enter(&owner.root);
            audits.spawn(worktree_timing::off_runtime(async move {
                // Keep the host alive until the audit ends, as in the maintenance pass.
                let _host = host;
                let _folder = folder;
                let result = checkouts
                    .audit_pool_repository_with_authority(&owner, config, paths, now)
                    .await;
                checkouts.finish_pool_audit(&repo_root, now, result);
            }));
        }
        while let Some(result) = audits.join_next().await {
            if let Err(error) = result {
                eprintln!("[{PREFRONTAL_MODULE_ID}] worktree pool audit task failed: {error}");
            }
        }
    }

    pub async fn maintain_worktree_pool(
        self: &Arc<Self>,
        host: Arc<dyn CheckoutHost>,
        now: i64,
    ) -> WorktreePoolTickTelemetry {
        self.maintain_worktree_pool_with_path_reader(host, now, || {
            self.store.list_worktree_task_paths()
        })
        .await
    }

    pub async fn maintain_worktree_pool_with_path_reader<F>(
        self: &Arc<Self>,
        host: Arc<dyn CheckoutHost>,
        now: i64,
        read_paths: F,
    ) -> WorktreePoolTickTelemetry
    where
        F: FnOnce() -> ManagerStoreResult<Vec<String>>,
    {
        use crate::checkouts::pool::{
            excess_ready_pool_slots, pool_slot_checkout_is_current,
            WORKTREE_POOL_FILL_ZOMBIE_AGE_MS,
        };
        let mut telemetry = WorktreePoolTickTelemetry::default();
        let cfg = self
            .settings
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .clone();
        let Some(roots) = self.pool_roots().await else {
            return telemetry;
        };
        let mut rows = match worktree_timing::measure("worktree_pool_rows", || {
            self.store.list_worktree_pool_slots(None)
        }) {
            Ok(rows) => rows,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] worktree pool enumeration failed: {error}");
                return telemetry;
            }
        };
        // A replacement checkout must never reclaim the previous incarnation's
        // paths or labels, even when it occupies the same filesystem path.
        worktree_timing::measure("worktree_pool_identity", || {
            rows.retain(pool_slot_checkout_is_current)
        });
        // A filling row with no directory cannot still have a useful in-flight materialization.
        // Prune only after a generous age and only on a definitive absence; a present path remains
        // under the existing fill-recovery logic, and an inspection error fails closed.
        let zombie_step = worktree_timing::Step::enter("worktree_pool_zombies");
        let mut pruned_zombie_ids = HashSet::new();
        for row in &rows {
            if row.state != WorktreePoolState::Filling
                || now.saturating_sub(row.created_at) <= WORKTREE_POOL_FILL_ZOMBIE_AGE_MS
            {
                continue;
            }
            let Some(_slot_guard) = self.slots.claim_pool_slot(row.pool_id) else {
                continue;
            };
            let _folder = crate::worktree_runtime::janitor::project_io::enter(&row.path);
            if !matches!(Path::new(&row.path).try_exists(), Ok(false)) {
                continue;
            }
            if matches!(
                self.store.delete_worktree_pool_slot(
                    row.pool_id,
                    row.row_version,
                    WorktreePoolState::Filling,
                ),
                Ok(WorktreePoolCasOutcome::Applied { .. })
            ) {
                pruned_zombie_ids.insert(row.pool_id);
                self.mark_pool_audit_due(&row.repo_root);
            }
        }
        rows.retain(|row| !pruned_zombie_ids.contains(&row.pool_id));
        drop(zombie_step);

        let mut repos = rows
            .iter()
            .map(|row| row.repo_root.clone())
            .collect::<HashSet<_>>();
        repos.extend(
            roots
                .values()
                .filter(|root| root.eligible)
                .map(|root| root.root.clone()),
        );
        if let Some(repo_root) = self.pool_project_repo_root() {
            repos.insert(repo_root);
        }
        repos.extend(
            self.pool
                .audits
                .lock()
                .expect("pool audit state poisoned")
                .keys()
                .cloned(),
        );
        if repos.is_empty() && (!cfg.pool.enabled || cfg.pool.size <= 0) {
            return telemetry;
        }
        let manager_paths = match worktree_timing::measure("worktree_owned_paths", read_paths) {
            Ok(paths) => Arc::new(paths.into_iter().collect::<HashSet<_>>()),
            Err(error) => {
                // A failed path snapshot must stop cleanup, not fabricate an empty set.
                eprintln!("[{PREFRONTAL_MODULE_ID}] worktree task path snapshot failed: {error}");
                return telemetry;
            }
        };

        // `pool.size` caps ready slots across all repositories, not per repository: every
        // approved root holding `size` warm checkouts multiplied the disk (and the code index
        // each checkout gets) by the number of roots. Warm slots go to the repositories that
        // launched worktree tasks most recently, and none to a repository without a launch in
        // the last week. A failed read keeps every slot and skips refill for this tick.
        let recent_launches = match worktree_timing::measure("worktree_recent_launches", || {
            self.pool.maintenance.recent_launches(&self.store, now)
        }) {
            Ok(recent) => recent,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] pool recent-launch read failed: {error}; keeping ready slots and deferring refill"
                );
                None
            }
        };
        let warm_order = recent_launches.as_deref().map(|recent| {
            crate::worktree_runtime::pool_ranking::warm_repository_order(
                recent,
                self.pool_project_repo_root(),
            )
        });
        let excess_ready = warm_order.as_deref().map_or_else(HashSet::new, |order| {
            excess_ready_pool_slots(&rows, order, cfg.pool.size, |row| {
                roots
                    .get(&row.repo_root)
                    .is_some_and(|root| root.eligible && root.matches_slot(row))
            })
        });

        // An authoritative removal, revocation, or owner change drains unadopted
        // slots. In-flight acquisitions remain under recovery's task/slot guards.
        let drain_step = worktree_timing::Step::enter("worktree_pool_drain");
        for row in &rows {
            let _folder = crate::worktree_runtime::janitor::project_io::enter(&row.repo_root);
            let missing_repo_root = crate::worktree::pool_repo_root_is_missing(&row.repo_root);
            let retired = missing_repo_root
                || !roots
                    .get(&row.repo_root)
                    .is_some_and(|root| root.eligible && root.matches_slot(row));
            let should_drain = match row.state {
                WorktreePoolState::Ready => {
                    let digest_changed = match crate::worktree::hydration_config_digest(
                        &cfg,
                        &row.repo_root,
                    ) {
                        Ok(digest) => {
                            row.hydration_config_digest.as_deref() != Some(digest.as_str())
                        }
                        Err(error) => {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] pool hydration config read failed for {}: {error}; holding the slot",
                                row.repo_root
                            );
                            false
                        }
                    };
                    retired
                        || !cfg.pool.enabled
                        || cfg.pool.size <= 0
                        || excess_ready.contains(&row.pool_id)
                        || row.last_verified_at.is_some_and(|verified| {
                            now.saturating_sub(verified) > cfg.pool.slot_max_age_ms
                        })
                        || digest_changed
                }
                WorktreePoolState::Reserved | WorktreePoolState::Filling => {
                    retired
                        || !cfg.pool.enabled
                        || cfg.pool.size <= 0
                        || now.saturating_sub(row.created_at) > 60_000
                }
                WorktreePoolState::Stale | WorktreePoolState::TearingDown => true,
                WorktreePoolState::Quarantined => retired,
                _ => false,
            };
            if !should_drain {
                continue;
            }
            let Some(_task_guard) = self.slots.claim(
                &format!("pool:repo:{}", row.repo_root),
                "pool repository maintenance",
            ) else {
                continue;
            };
            let Some(slot_guard) = self.slots.claim_pool_slot(row.pool_id) else {
                continue;
            };
            let referenced = manager_paths.contains(&row.path);
            if referenced {
                let _ = self.store.transition_worktree_pool(
                    row.pool_id,
                    row.row_version,
                    row.state,
                    WorktreePoolState::Quarantined,
                    now,
                );
                continue;
            }
            // Claim TearingDown from the row's actual durable state. Fabricating Applied for
            // Ready/Reserved/Filling leaves the store unchanged, so the later delete (which
            // requires TearingDown) loses and the same row is selected again on the next tick.
            // A crash-orphaned TearingDown row takes this same CAS so the winner still owns the
            // incremented version before touching the filesystem.
            let claim = self.store.transition_worktree_pool(
                row.pool_id,
                row.row_version,
                row.state,
                WorktreePoolState::TearingDown,
                now,
            );
            let WorktreePoolCasOutcome::Applied { row_version } =
                claim.unwrap_or(WorktreePoolCasOutcome::Lost {
                    current: Some(row.row_version),
                })
            else {
                continue;
            };
            let repo_root = row.repo_root.clone();
            let path = row.path.clone();
            let branch = row.branch.clone();
            let config = cfg.clone();
            let store = Arc::clone(&self.store);
            let removed = tokio::task::spawn_blocking(move || {
                let _slot_guard = slot_guard;
                if missing_repo_root {
                    crate::worktree::remove_missing_repo_pool_slot(
                        &config, &repo_root, &path, &branch,
                    )
                    .is_ok()
                } else {
                    crate::worktree::remove_pool_worktree(
                        &store, &config, &repo_root, &path, &branch, now,
                    )
                    .is_ok()
                }
            })
            .await
            .unwrap_or(false);
            self.mark_pool_audit_due(&row.repo_root);
            if removed {
                let _ = self.store.delete_worktree_pool_slot(
                    row.pool_id,
                    row_version,
                    WorktreePoolState::TearingDown,
                );
            } else {
                let _ = self.store.transition_worktree_pool(
                    row.pool_id,
                    row_version,
                    WorktreePoolState::TearingDown,
                    WorktreePoolState::Quarantined,
                    now,
                );
            }
        }

        // A consumed directory belongs to its task, but its old pool branch is still cleaned up by
        // this pass. Delete that branch before its registry row, recording failures in one bounded
        // per-repository counter instead of leaving unbounded error rows.
        drop(drain_step);
        let labels_step = worktree_timing::Step::enter("worktree_pool_labels");
        for row in &rows {
            if row.state != WorktreePoolState::Consumed {
                continue;
            }
            let Some(slot_guard) = self.slots.claim_pool_slot(row.pool_id) else {
                continue;
            };
            let repo_root = row.repo_root.clone();
            let branch = row.branch.clone();
            let _folder = crate::worktree_runtime::janitor::project_io::enter(&repo_root);
            let deleted = tokio::task::spawn_blocking(move || {
                let _slot_guard = slot_guard;
                crate::worktree::delete_pool_branch(&repo_root, &branch).is_ok()
            })
            .await
            .unwrap_or(false);
            self.mark_pool_audit_due(&row.repo_root);
            if deleted {
                let _ = self.store.delete_worktree_pool_slot(
                    row.pool_id,
                    row.row_version,
                    WorktreePoolState::Consumed,
                );
            } else {
                let _ = self.store.record_worktree_pool_label_failure(
                    &row.repo_root,
                    &format!("failed to delete consumed pool label {}", row.branch),
                    now,
                );
            }
        }

        // Load shedding applies only after row-state cleanup, but before any repository audit. A
        // skipped audit keeps its due bit and retries on the next unloaded tick.
        drop(labels_step);
        let host_is_loaded = host.host_load_1m() > cfg.pool.load_threshold_1m;
        if !host_is_loaded {
            repos.retain(|repo| roots.get(repo).is_some_and(|root| root.eligible));
            worktree_timing::measure_async(
                "worktree_pool_audits",
                self.run_due_pool_audits(&host, repos, &cfg, Arc::clone(&manager_paths), now),
            )
            .await;
        }

        if !cfg.pool.enabled || cfg.pool.size <= 0 || host_is_loaded {
            return telemetry;
        }
        let _refill_step = worktree_timing::Step::enter("worktree_pool_refill");
        // Fill candidates are the repositories that launched worktree tasks in the last week,
        // most recent first, not this process's own project_root: in production that path is a
        // per-process temp directory that exists only to give the daemon a location for its
        // shell state. Test rigs run the daemon inside a real repository, which
        // `warm_repository_order` ranks it after every recently launched one.
        let discovery_started = Instant::now();
        let Some(candidate_repos) = warm_order else {
            return telemetry;
        };
        telemetry.discovery_population = candidate_repos.len();
        telemetry.discovery_duration_ms = discovery_started
            .elapsed()
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;
        // The cap counts every repository's slots together. Reserved and filling rows, quarantined
        // rows and known orphan directories count towards the `size + 2` occupancy bound, so a
        // failing fill cannot keep adding checkouts.
        let current_rows = match worktree_timing::measure("worktree_pool_rows", || {
            self.store.list_worktree_pool_slots(None)
        }) {
            Ok(rows) => rows
                .into_iter()
                .filter(pool_slot_checkout_is_current)
                .collect::<Vec<_>>(),
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] pool slot count read failed: {error}; skipping refill"
                );
                return telemetry;
            }
        };
        let occupied = current_rows
            .iter()
            .filter(|row| row.state != WorktreePoolState::Consumed)
            .count()
            + self.known_pool_orphan_directory_total();
        let ready = current_rows
            .iter()
            .filter(|row| {
                row.state == WorktreePoolState::Ready
                    && roots
                        .get(&row.repo_root)
                        .is_some_and(|root| root.matches_slot(row))
            })
            .count();
        if ready >= cfg.pool.size as usize || occupied >= cfg.pool.size as usize + 2 {
            return telemetry;
        }
        let live_starting_repos = match worktree_timing::measure_async(
            "worktree_starting_tasks",
            crate::worktree_runtime::pool_refill::starting_repositories(Arc::clone(&self.store)),
        )
        .await
        {
            Ok(repos) => repos,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] starting worktree task read failed: {error}; deferring refill"
                );
                return telemetry;
            }
        };
        // At most one new slot reservation per maintenance pass across all repositories, for the
        // most recently launched eligible repository. Full pools skip checkout reads and Git HEAD
        // discovery, but still use the launch ranking above to retire dormant slots.
        let eligible_repos = candidate_repos
            .into_iter()
            .filter(|repo| {
                roots.get(repo).is_some_and(|root| root.eligible)
                    && !live_starting_repos.contains(repo)
            })
            .collect::<Vec<_>>();
        // Reading a repository's HEAD runs Git, so the search runs on the blocking pool.
        let head = tokio::task::spawn_blocking(
            crate::worktree_runtime::janitor::project_io::wrap_blocking(move || {
                eligible_repos.into_iter().find_map(|repo| {
                    let _folder = crate::worktree_runtime::janitor::project_io::enter(&repo);
                    // A repository whose checkout is missing is skipped, rather than reserving a slot
                    // that fails to fill and is drained again on every maintenance pass.
                    crate::worktree::repository_head_sha(&repo)
                        .ok()
                        .map(|base_sha| (repo, base_sha))
                })
            }),
        )
        .await;
        let Ok(Some((repo_root, base_sha))) = head else {
            return telemetry;
        };
        let Ok(fill_permit) = Arc::clone(&self.pool.fill_lane).try_acquire_owned() else {
            return telemetry;
        };
        let _folder = crate::worktree_runtime::janitor::project_io::enter(&repo_root);
        let Ok(prefix) = crate::worktree::pool_path_prefix(&cfg, &repo_root) else {
            return telemetry;
        };
        let token = format!("fill-{}-{now}", std::process::id());
        let owner = &roots[&repo_root];
        if !host
            .serve_pool_project_config(Path::new(&repo_root), &owner.project_id)
            .await
        {
            return telemetry;
        }
        let binding_json = owner
            .binding
            .as_ref()
            .and_then(|binding| serde_json::to_string(binding).ok());
        let Ok(slot) = self.store.reserve_owned_worktree_pool_slot(
            &repo_root,
            Some(&owner.project_id),
            binding_json.as_deref(),
            &prefix.to_string_lossy(),
            "alfonso/pool/",
            &token,
            now,
        ) else {
            return telemetry;
        };
        let checkouts = Arc::clone(self);
        let config = crate::worktree_runtime::service_items::settings_for_repository(
            &cfg,
            &repo_root,
            &self.settings.project_root,
        );
        let repo_for_fill = repo_root.clone();
        let _ = tokio::task::spawn_blocking(move || {
            // A detached fill can finish after the maintenance pass that reserved it.
            let _host = host;
            let _fill_permit = fill_permit;
            let Some(_slot_guard) = checkouts.slots.claim_pool_slot(slot.pool_id) else {
                return;
            };
            let Ok(Some(current)) = checkouts.store.get_worktree_pool_slot(slot.pool_id) else {
                return;
            };
            if current.state != WorktreePoolState::Reserved
                || current.fill_attempt_token != slot.fill_attempt_token
            {
                return;
            }
            let Ok(WorktreePoolCasOutcome::Applied { row_version }) =
                checkouts.store.transition_worktree_pool(
                    slot.pool_id,
                    current.row_version,
                    WorktreePoolState::Reserved,
                    WorktreePoolState::Filling,
                    now,
                )
            else {
                return;
            };
            // Look up links to sibling repositories just once during pool fill.
            let launch = crate::worktree::LaunchMemo::new();
            let _launch = launch.enter();
            let result = crate::worktree::materialize_pool_worktree(
                &repo_for_fill,
                &slot.path,
                &slot.branch,
                &base_sha,
            )
            .map(|_| {
                let mut worktree = crate::worktree::TaskWorktree::new(
                    slot.path.clone(),
                    slot.branch.clone(),
                    base_sha.clone(),
                    repo_for_fill.clone(),
                    config.hydrate_enabled_for(&repo_for_fill),
                    false,
                    Vec::new(),
                );
                let config = config.for_preparation(&worktree);
                crate::worktree::worktree_include::copy_before_dependencies(
                    &worktree.repo_root,
                    &worktree.path,
                );
                crate::worktree::hydrate_task_worktree(&mut worktree, &config);
                crate::worktree::prepare::run(&worktree, &config)
                    .map_err(crate::worktree::WorktreeError::Io)?;
                if crate::worktree::hydration_has_failures(&worktree)
                    || worktree
                        .recorded_dirty_status(&slot.branch)
                        .as_deref()
                        .is_none_or(|status| !status.is_empty())
                {
                    return Err(crate::worktree::WorktreeError::Io(
                        "pool hydration or clean-status verification failed".to_string(),
                    ));
                }
                let latest = checkouts
                    .store
                    .get_worktree_pool_slot(slot.pool_id)
                    .map_err(|error| crate::worktree::WorktreeError::Io(error.to_string()))?
                    .ok_or_else(|| {
                        crate::worktree::WorktreeError::Io("pool row disappeared".to_string())
                    })?;
                if latest.state != WorktreePoolState::Filling
                    || latest.row_version != row_version
                    || latest.fill_attempt_token != slot.fill_attempt_token
                {
                    return Err(crate::worktree::WorktreeError::Io(
                        "pool fill claim was lost before publish".to_string(),
                    ));
                }
                let head = crate::worktree::branch_head_sha(&repo_for_fill, &slot.branch)
                    .ok_or_else(|| {
                        crate::worktree::WorktreeError::Git("pool branch disappeared".to_string())
                    })?;
                let digest = crate::worktree::hydration_config_digest(&config, &repo_for_fill)
                    .map_err(crate::worktree::WorktreeError::Io)?;
                match checkouts.store.publish_worktree_pool_ready(
                    slot.pool_id,
                    row_version,
                    &slot.fill_attempt_token,
                    &head,
                    &digest,
                    now,
                ) {
                    Ok(WorktreePoolCasOutcome::Applied { .. }) => Ok(()),
                    Ok(WorktreePoolCasOutcome::Lost { .. }) => Err(
                        crate::worktree::WorktreeError::Io("pool fill claim was lost".to_string()),
                    ),
                    Err(error) => Err(crate::worktree::WorktreeError::Io(error.to_string())),
                }
            });
            if result.is_err() {
                // The upkeep drops the row of a changed folder and leaves the folder. A preparation
                // that keeps failing would leave one more each time, so clean up right here.
                let _ = crate::worktree::discard_pool_worktree(
                    &repo_for_fill,
                    &slot.path,
                    &slot.branch,
                );
                let _ = checkouts.store.transition_worktree_pool(
                    slot.pool_id,
                    row_version,
                    WorktreePoolState::Filling,
                    WorktreePoolState::Stale,
                    now,
                );
                checkouts.mark_pool_audit_due(&repo_for_fill);
            }
        });
        telemetry
    }
}

/// The pool owner is a project/root pair, with the same checkout lifetime that
/// launch admission uses. Legacy single-root projects retain unbound slots.
#[derive(Debug, Clone)]
pub struct PoolRoot {
    pub project_id: String,
    pub root: String,
    pub binding: Option<crate::projects_consumer::ExecutionBinding>,
    pub eligible: bool,
}

impl PoolRoot {
    pub fn matches_slot(&self, slot: &WorktreePoolRecord) -> bool {
        let binding = slot
            .execution_binding_json
            .as_deref()
            .map(serde_json::from_str::<crate::projects_consumer::ExecutionBinding>);
        slot.repo_root == self.root
            && (slot.project_id.as_deref() == Some(self.project_id.as_str())
                || (slot.project_id.is_none() && self.binding.is_none()))
            && match binding {
                Some(Ok(binding)) => self.binding.as_ref() == Some(&binding),
                Some(Err(_)) => false,
                None => self.binding.is_none(),
            }
    }
}

/// Do not rely solely on a store query's root filter: every candidate must agree
/// with the launch's selected root before any checkout or ownership transfer.
pub fn pool_slot_matches_task(
    slot: &WorktreePoolRecord,
    planned: &crate::worktree::TaskWorktree,
    owner: &PoolRoot,
) -> bool {
    slot.repo_root == planned.repo_root
        && owner.matches_slot(slot)
        && planned
            .project_id_hint
            .as_ref()
            .is_none_or(|id| id == &owner.project_id)
        && planned.execution_binding == owner.binding
}

pub fn pool_slot_checkout_is_current(slot: &WorktreePoolRecord) -> bool {
    let Some(json) = slot.execution_binding_json.as_deref() else {
        return true;
    };
    let Ok(binding) = serde_json::from_str::<crate::projects_consumer::ExecutionBinding>(json)
    else {
        return false;
    };
    let _folder = crate::worktree_runtime::janitor::project_io::enter(&slot.repo_root);
    binding.root == slot.repo_root
        && slot.project_id.as_deref() == Some(binding.project_id.as_str())
        && crate::task_lifecycle::launch_admission::read_checkout_identity(&slot.repo_root)
            .is_ok_and(|(common, incarnation)| {
                common == binding.common_dir && incarnation == binding.incarnation
            })
}

/// A fill flight may be slow, but an absent directory after a day proves the persisted filling row
/// is a zombie rather than an active materialization. Existing paths remain with normal fill recovery.
pub const WORKTREE_POOL_FILL_ZOMBIE_AGE_MS: i64 = 24 * 60 * 60 * 1_000;

/// Periodically audit stable repositories for leftover pool refs and directories without
/// running Git on every maintenance tick.
pub const WORKTREE_POOL_AUDIT_INTERVAL_MS: i64 = 10 * 60_000;
/// Bound the Git/filesystem pressure when a fleet-wide boot or backstop audit becomes due.
pub const POOL_AUDIT_CONCURRENCY: usize = 4;

#[derive(Debug, Clone, Copy)]
pub struct PoolAuditState {
    pub audit_due: bool,
    pub audit_in_flight: bool,
    pub last_audit_at: Option<i64>,
    pub remaining_orphan_directories: usize,
}

prefrontal_core::held_bytes!(none: PoolAuditState);

impl Default for PoolAuditState {
    fn default() -> Self {
        Self {
            audit_due: true,
            audit_in_flight: false,
            last_audit_at: None,
            remaining_orphan_directories: 0,
        }
    }
}

/// If recovery cannot obtain the task and slot locks for this long, it records that recovery
/// is waiting for the guards without touching the directory. The original Git/filesystem
/// operation remains the only owner until its blocking job finishes and releases both locks.
pub const POOL_GUARD_ESCALATION_MS: i64 = 10 * 60_000;

/// Ready slots beyond the global `size` cap. Slots are kept in `order` of their repositories
/// (newest slot first within one repository); slots of a repository missing from `order`, or
/// failing `keepable` (for example a retired root, drained anyway), are never kept.
pub fn excess_ready_pool_slots(
    rows: &[prefrontal_core::manager::store::WorktreePoolRecord],
    order: &[String],
    size: i64,
    keepable: impl Fn(&prefrontal_core::manager::store::WorktreePoolRecord) -> bool,
) -> HashSet<i64> {
    let mut ready = rows
        .iter()
        .filter(|row| row.state == WorktreePoolState::Ready)
        .map(|row| {
            let rank = keepable(row)
                .then(|| order.iter().position(|repo| repo == &row.repo_root))
                .flatten();
            (rank, row)
        })
        .collect::<Vec<_>>();
    ready.sort_by_key(|(rank, row)| {
        (
            rank.unwrap_or(usize::MAX),
            std::cmp::Reverse(row.created_at),
            row.pool_id,
        )
    });
    let keep = usize::try_from(size.max(0)).unwrap_or(usize::MAX);
    ready
        .into_iter()
        .enumerate()
        .filter(|(index, (rank, _))| rank.is_none() || *index >= keep)
        .map(|(_, (_, row))| row.pool_id)
        .collect()
}

/// True when the directory named by the task's `worktree.path` belongs to a pool slot that has
/// not been handed to a task (any state but consumed, for example ready or filling). Pool slot names are
/// never reused, so a task row naming such a slot can only be left over from an earlier state;
/// either way the slot's files are not the task's to delete. When the pool rows cannot be read,
/// ownership is unknown, so this answers true and the directory is left alone.
pub(crate) fn worktree_path_held_by_live_pool_slot(
    store: &AlfonsoCoreStore,
    worktree: &crate::worktree::TaskWorktree,
) -> bool {
    store
        .list_worktree_pool_slots(Some(&worktree.repo_root))
        .map(|slots| {
            slots
                .iter()
                .any(|slot| slot.path == worktree.path && slot.state != WorktreePoolState::Consumed)
        })
        .unwrap_or(true)
}

pub fn reclaim_pool_path_owners(
    store: &AlfonsoCoreStore,
    candidate: &crate::disk_truth::DiskTruthCandidate,
    now: i64,
    review_grace_ms: i64,
) -> Result<Option<Vec<ManagerTaskRecord>>, String> {
    reclaim_pool_owner_records(
        store,
        &candidate.task_id,
        &candidate.path,
        now,
        review_grace_ms,
    )
}

pub fn reclaim_pool_owner_records(
    store: &AlfonsoCoreStore,
    task_id: &str,
    path: &Path,
    now: i64,
    review_grace_ms: i64,
) -> Result<Option<Vec<ManagerTaskRecord>>, String> {
    if !path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix("pool-"))
        .is_some_and(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return Ok(None);
    }
    if matches!(path.try_exists(), Ok(false)) {
        return Ok(None);
    }
    let owners = store
        .worktree_reclaim_path_owners(path)
        .map_err(|error| error.to_string())?;
    if !owners
        .first()
        .is_some_and(|owner| owner.background_task_id == task_id)
        || owners.iter().any(|owner| {
            !task_is_terminal_for_worktree_reclaim(owner)
                || store
                    .is_task_paused(&owner.background_task_id)
                    .unwrap_or(true)
                || worktree_retained_for_task(store, owner, now)
                || worktree_resume_retention_active(store, owner, now, review_grace_ms)
        })
    {
        return Err("another task still owns this worktree path, so it stays until that task is done with it".into());
    }
    Ok(Some(owners))
}

/// The pool slot paths of one reclaim pass, listed and canonicalized once, for the first pool
/// check of every disk candidate. It classifies exactly as `disk_truth_pool_lookup` does: a slot
/// whose directory is gone owns nothing, and any other unreadable slot fails every lookup closed.
/// A removal still re-reads the slot rows with `disk_truth_pool_lookup` before deleting.
pub struct PoolPathSnapshot {
    canonical: Result<HashSet<PathBuf>, String>,
}

impl PoolPathSnapshot {
    pub fn load(store: &AlfonsoCoreStore) -> Self {
        let slots = match store.list_worktree_pool_slots(None) {
            Ok(slots) => slots,
            Err(error) => return Self::failed(format!("pool slot listing failed: {error}")),
        };
        let mut canonical = HashSet::new();
        for slot in slots {
            match std::fs::canonicalize(&slot.path) {
                Ok(path) => {
                    canonical.insert(path);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Self::failed(format!(
                        "pool path {} cannot be canonicalized: {error}",
                        slot.path
                    ));
                }
            }
        }
        Self {
            canonical: Ok(canonical),
        }
    }

    pub fn failed(error: String) -> Self {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: disk-truth pool lookup failed for this reclaim pass: {error}");
        Self {
            canonical: Err(error),
        }
    }

    pub fn lookup(
        &self,
        candidate: &crate::disk_truth::DiskTruthCandidate,
    ) -> crate::worktree_reclaim::PoolLookup {
        match &self.canonical {
            Ok(paths) if paths.contains(&candidate.path) => {
                crate::worktree_reclaim::PoolLookup::PoolSlot
            }
            Ok(_) => crate::worktree_reclaim::PoolLookup::NotPool,
            Err(_) => crate::worktree_reclaim::PoolLookup::LookupFailed,
        }
    }
}

pub fn disk_truth_pool_lookup(
    store: &AlfonsoCoreStore,
    candidate: &crate::disk_truth::DiskTruthCandidate,
) -> crate::worktree_reclaim::PoolLookup {
    let slots = match store.list_worktree_pool_slots(None) {
        Ok(slots) => slots,
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: disk-truth pool lookup failed for {}: {error}",
                candidate.path.display()
            );
            return crate::worktree_reclaim::PoolLookup::LookupFailed;
        }
    };
    let pool_paths = slots
        .into_iter()
        .map(|slot| PathBuf::from(slot.path))
        .collect::<Vec<_>>();
    match crate::disk_truth::classify_pool_path(candidate, &pool_paths) {
        Ok(crate::disk_truth::PoolClassification::PoolSlot) => {
            crate::worktree_reclaim::PoolLookup::PoolSlot
        }
        Ok(crate::disk_truth::PoolClassification::NotPool) => {
            crate::worktree_reclaim::PoolLookup::NotPool
        }
        Ok(crate::disk_truth::PoolClassification::Unchecked) => {
            crate::worktree_reclaim::PoolLookup::LookupFailed
        }
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: disk-truth pool path inspection failed for {}: {error}",
                candidate.path.display()
            );
            crate::worktree_reclaim::PoolLookup::LookupFailed
        }
    }
}

// Adopted pool checkouts keep pool-N names, so disk enumeration cannot infer their
// task ids. recorded_cache_candidate checks configured-root containment and captures directory
// identity and mtimes; disk reclaim still checks age, task/pool ownership, liveness and preservation.
pub fn append_terminal_pool_reclaim_candidates(
    store: &AlfonsoCoreStore,
    root: &Path,
    nested: &[PathBuf],
    now: i64,
    report: &mut crate::disk_truth::EnumerationReport,
) {
    let ids = match store.terminal_pool_worktree_cache_task_ids() {
        Ok(ids) => ids,
        Err(error) => {
            report
                .diagnostics
                .push(crate::disk_truth::DiskTruthDiagnostic {
                    path: root.to_path_buf(),
                    task_id: None,
                    check: "pool_task_lookup".into(),
                    error: error.to_string(),
                });
            return;
        }
    };
    for id in ids {
        let Ok(Some(task)) = store.get_task(&id) else {
            continue;
        };
        let Some(worktree) = parse_worktree(&task) else {
            continue;
        };
        let path = Path::new(&worktree.path);
        let _folder = crate::worktree_runtime::janitor::project_io::enter(path);
        if crate::worktree_runtime::reclaim_retry::cooling_down(
            path,
            crate::worktree_runtime::reclaim_retry::Leg::Disk,
            now,
        ) {
            continue;
        }
        match crate::disk_truth::recorded_cache_candidate(root, nested, &id, path) {
            Ok(candidate) => {
                if !store
                    .worktree_reclaim_path_owners(&candidate.path)
                    .ok()
                    .and_then(|owners| owners.into_iter().next())
                    .is_some_and(|owner| owner.background_task_id == id)
                {
                    continue;
                }
                if !report
                    .candidates
                    .iter()
                    .any(|existing| existing.path == candidate.path)
                {
                    report.candidates.push(candidate);
                }
            }
            Err(error) => {
                if !matches!(path.try_exists(), Ok(false)) {
                    report
                        .diagnostics
                        .push(crate::disk_truth::DiskTruthDiagnostic {
                            path: path.to_path_buf(),
                            task_id: Some(id),
                            check: "pool_task_path".into(),
                            error,
                        });
                }
            }
        }
    }
}

#[derive(Debug, serde::Deserialize)]
pub struct PoolAcquireIntent {
    pub task_id: String,
    pub target_task_branch: String,
    pub expected_pool_branch: String,
    pub expected_pool_sha: String,
    pub expected_base_sha: String,
    pub task_worktree_version: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolRecoveryClassification {
    Unmutated,
    Restored,
    Forward,
    Quarantine,
}

pub fn pool_recovery_can_forward_adopt(
    repo_root: &str,
    path: &str,
    target_branch: &str,
    expected_base_sha: &str,
) -> bool {
    let Ok(_git) = crate::worktree::pool_git_scope(repo_root, path, expected_base_sha) else {
        return false;
    };
    crate::worktree::branch_head_sha(repo_root, target_branch).as_deref() == Some(expected_base_sha)
        && crate::worktree::registered_worktree_on_branch_at(
            repo_root,
            path,
            target_branch,
            expected_base_sha,
        )
        && crate::worktree::read_worktree_dirty_status(path)
            .as_deref()
            .is_some_and(str::is_empty)
}
