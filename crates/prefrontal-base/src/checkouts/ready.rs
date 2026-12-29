//! Repair needed before a checkout can be used again.

use super::host::CheckoutHost;
use super::remove::maybe_interfere_worktree_cas;
use super::Checkouts;
use crate::clock::now_ms;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_runtime::service_items::{settings_for_repository, WorktreeOpGuard};
use crate::worktree_runtime::{checkout_removed_detail, recreated_checkout, WorktreeReadinessMode};
use prefrontal_core::manager::store::{ManagerTaskStore, WorktreeCasOutcome};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::path::Path;
use std::sync::Arc;
#[cfg(any(test, feature = "test-support"))]
use std::sync::Mutex;

/// Revival keeps a used checkout's node_modules and refuses one whose store lacks a
/// lock-required package (`worktree_node_replacement_refused`), because the worker's processes
/// may still be reading it. When the task has no live run (its state is terminal) and the
/// process probe finds no process with its working directory inside the checkout, the tree is
/// replaced the way a fresh checkout is hydrated: a clone from a complete source, or a frozen
/// install. A non-terminal state, a live process, or a process probe that cannot answer
/// returns `refusal` unchanged. Called at most once per readiness pass.
pub fn repair_stale_revival_dependencies(
    task_id: &str,
    task_state: &str,
    wt: &mut crate::worktree::TaskWorktree,
    cfg: &crate::worktree::WorktreesConfig,
    preserve: crate::worktree::HydrationRemovalHook<'_>,
    refusal: String,
) -> Result<(), String> {
    let terminal = prefrontal_core::manager::task_state::parse_state_token(task_state)
        .is_some_and(|state| state.is_terminal());
    let in_use = if !terminal {
        Some(format!("task state {task_state} may have a live run"))
    } else {
        match crate::worktree_runtime::activity::live_process_in_worktree(Path::new(&wt.path)) {
            Ok(None) => None,
            Ok(Some(pid)) => Some(format!(
                "live process pid={pid} has cwd inside the worktree"
            )),
            Err(error) => Some(format!("process cwd probe unavailable: {error}")),
        }
    };
    if let Some(reason) = in_use {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] task {task_id}: stale node_modules store in {} not repaired before revival: {reason}",
            wt.path
        );
        return Err(refusal);
    }
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] task {task_id}: repairing node_modules in {} before revival: stale store ({refusal}); task is {task_state} and no process has its cwd inside the worktree",
        wt.path
    );
    crate::worktree::hydrate_task_dependencies(
        wt,
        cfg,
        Some(preserve),
        crate::worktree::ExistingDependencies::MayReplace,
    )
}

#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_BRANCH_READY_ERROR_IDENTITY_BREAK: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_BRANCH_READY_IDENTITY_REFUSALS: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
type WriteGate = (
    String,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

#[cfg(any(test, feature = "test-support"))]
pub static READINESS_WRITE_GATE: Mutex<Option<WriteGate>> = Mutex::new(None);

impl Checkouts {
    /// Ensure a mason task's worktree is on-disk + hydrated before its worker is prompted.
    /// No-op for a non-worktree task. Three steps on the blocking pool (pure git/fs):
    ///   1. RE-MATERIALIZE: if the directory was reclaimed by the inactivity backstop (branch kept),
    ///      re-create it from the branch (a continuation prompt after reclaim). A live dir is a no-op.
    ///   2. HYDRATE: run the deferred heavy COW seed if `hydration_pending` (set by create + by a
    ///      re-materialize). Build caches are best effort; dependency trees require a matching
    ///      completed-install receipt or a successful frozen install, even on prepared revivals.
    ///      An existing worker gets its message even when that install fails: the failure stays on
    ///      the record, and the message carries the same notice a first message would.
    ///   3. PERSIST: write the updated worktree record (hydrated_paths set, hydration_pending cleared,
    ///      or the re-created path) so a later pass does not redo it.
    /// Returns false when checkout/context/dependency readiness cannot be established; the caller
    /// defers prompting to recovery rather than using a missing or incomplete tree. Idempotent.
    pub async fn ensure_worktree_ready(
        &self,
        host: &dyn CheckoutHost,
        task: &ManagerTaskRecord,
        mode: WorktreeReadinessMode,
    ) -> bool {
        self.ensure_worktree_ready_detail(host, task, mode)
            .await
            .is_none()
    }

    /// Like `ensure_worktree_ready` but returns the blocking reason on failure (None = ready).
    /// A worktree-version loss is retried once from a fresh durable read; a second loss leaves the
    /// prompt path with the typed `worktree_not_ready` retryable result instead of clobbering a newer
    /// worktree owner.
    pub async fn ensure_worktree_ready_detail(
        &self,
        host: &dyn CheckoutHost,
        task: &ManagerTaskRecord,
        mode: WorktreeReadinessMode,
    ) -> Option<String> {
        let Some(guard) = self
            .slots
            .claim(&task.background_task_id, "worktree readiness/hydration")
        else {
            return Some(self.slots.busy_reason(&task.background_task_id));
        };
        self.ensure_worktree_ready_detail_held(host, task, &guard, mode)
            .await
    }

    /// Readiness under a guard the caller already holds. A follow-up revival
    /// must keep the task's worktree-op exclusion from readiness through the
    /// terminal-to-running claim: the terminal cache purge takes the same guard,
    /// and when readiness released it before the claim, a purge could win its
    /// store CAS in the gap and delete `target/` under a worker that had just
    /// gone running. The guard reference proves the caller holds it for the whole span.
    pub async fn ensure_worktree_ready_detail_held(
        &self,
        host: &dyn CheckoutHost,
        task: &ManagerTaskRecord,
        guard: &WorktreeOpGuard,
        mode: WorktreeReadinessMode,
    ) -> Option<String> {
        let task_id = task.background_task_id.clone();
        for attempt in 0..2 {
            let current = match self.store.get_task(&task_id) {
                Ok(Some(current)) => current,
                Ok(None) => return Some(format!("worktree task {task_id} no longer exists")),
                Err(e) => return Some(format!("read worktree task {task_id}: {e}")),
            };
            let Some(mut wt) = parse_worktree(&current) else {
                return None;
            };
            if let Err(error) = host.revalidate_task_root(&current, mode).await {
                return Some(error.message);
            }
            let (record_store, mut worktree_version) =
                (Arc::clone(&self.store), current.worktree_version);
            let hydration_prompt = current.initial_prompt_json.clone();
            let hydration_addendum = current.prompt.clone();
            let task_state = current
                .task_state
                .clone()
                .unwrap_or_else(|| current.status_snapshot.clone());
            let run_anchor = current.started_at.unwrap_or(current.time_created);
            let cfg = settings_for_repository(
                &self.settings.worktrees.lock().expect("worktrees poisoned"),
                &wt.repo_root,
                &self.settings.project_root,
            );
            let tells_worker = matches!(mode, WorktreeReadinessMode::ExistingWorker);
            let mut enrichment = match &self.enrichment {
                Some(hook) => match hook.begin(self.store.as_ref(), &task_id) {
                    Ok(run) => run,
                    Err(error) => return Some(error),
                },
                None => None,
            };
            let task_id_for_blocking = task_id.clone();
            // Hydration may replace a partial cache directory; artifacts the task declared inside
            // it are preserved first, exactly as the build-output drop does.
            let declared_artifacts = crate::artifact_preservation::declared_artifacts_for_task(
                self.store.as_ref(),
                &task_id,
            );
            if let Some(run) = enrichment.as_mut() {
                if let Err(error) = run.gather(&self.store, &self.projects).await {
                    return Some(error);
                }
            }
            let blocking_guard = guard.clone();
            let updated = tokio::task::spawn_blocking(move || {
                // Cancellation drops the async waiter, but not a started blocking job.
                let _guard = blocking_guard;
                // Re-creation, hydration and the build budget each make sure the
                // container's sibling links exist; one memo lets them share one scan.
                let launch = crate::worktree::LaunchMemo::new();
                let _launch = launch.enter();
                // Re-materialize a reclaimed directory from its surviving branch.
                let recreated = recreated_checkout::make_if_gone(
                    record_store.as_ref(),
                    &mut wt,
                    &cfg,
                    &current,
                    &mut worktree_version,
                )
                .map_err(|e| checkout_removed_detail(&task_id_for_blocking, e))?;
                let cfg = cfg.for_preparation(&wt);
                // Initial launch already tried dependency hydration and reported any
                // failure in the first prompt. Do not retry it or defer that prompt.
                // Revivals still protect dependency trees a worker may be using.
                if !(task_state == "starting"
                    && crate::worktree::node_hydration_failure(&wt).is_some())
                {
                    let task_id = task_id_for_blocking.clone();
                    let worktree_path = wt.path.clone();
                    let preserve = move |rel: &str, path: &std::path::Path| {
                        let declared = declared_artifacts
                            .as_ref()
                            .map_err(|error| error.to_string())?;
                        let outcome = crate::artifact_preservation::preserve_declared_artifacts(
                            &crate::artifact_preservation::preserved_artifacts_root(),
                            &task_id,
                            std::path::Path::new(&worktree_path),
                            &[(rel.to_string(), path.to_path_buf())],
                            declared,
                            now_ms(),
                        );
                        crate::artifact_preservation::log_outcome(&task_id, &outcome);
                        if outcome.retain.is_empty() {
                            Ok(())
                        } else {
                            Err(format!(
                                "declared artifacts could not be preserved: {}",
                                outcome.notices.join("; ")
                            ))
                        }
                    };
                    let pending = wt.hydration_pending
                        || crate::worktree::has_missing_purged_cargo_output(&wt, run_anchor);
                    let failure = if pending {
                        crate::worktree::hydrate_task_worktree_preserving(&mut wt, &cfg, &preserve);
                        crate::worktree::take_node_hydration_failure(&mut wt)
                    } else {
                        // A revived checkout has been used by its worker, whose processes may
                        // still read node_modules: keep the existing tree (refusing with
                        // worktree_node_replacement_refused only when its store lacks a
                        // lock-required package). That refusal is repaired here only when the
                        // task is terminal and no process has its working directory inside the
                        // checkout.
                        crate::worktree::take_node_hydration_failure(&mut wt);
                        crate::worktree::hydrate_task_dependencies(
                            &mut wt,
                            &cfg,
                            Some(&preserve),
                            crate::worktree::ExistingDependencies::Keep,
                        )
                        .err()
                    };
                    let failure = match failure {
                        Some(error) if crate::worktree::is_node_replacement_refusal(&error) => {
                            let failure = repair_stale_revival_dependencies(
                                &task_id_for_blocking,
                                &task_state,
                                &mut wt,
                                &cfg,
                                &preserve,
                                error,
                            )
                            .err();
                            if failure.is_none() && pending {
                                crate::worktree::mark_node_packages_present(&mut wt);
                            }
                            failure
                        }
                        failure => failure,
                    };
                    if let Some(error) = failure {
                        if (!tells_worker && !crate::worktree::node_install_is_off(&error))
                            || crate::worktree::is_node_replacement_refusal(&error)
                        {
                            return Err(error);
                        }
                        crate::worktree::record_node_hydration_failure(&mut wt, &error);
                    }
                }
                let frozen_inputs = enrichment
                    .as_ref()
                    .map(|run| run.frozen_inputs())
                    .unwrap_or_default();
                #[cfg(any(test, feature = "test-support"))]
                {
                    let gate = {
                        let mut gate = READINESS_WRITE_GATE.lock().unwrap();
                        if gate
                            .as_ref()
                            .is_some_and(|(id, _, _)| id == &task_id_for_blocking)
                        {
                            gate.take()
                        } else {
                            None
                        }
                    };
                    if let Some((_, reached, resume)) = gate {
                        let _ = reached.send(());
                        let _ = resume.blocking_recv();
                    }
                }
                crate::worktree::hydrate_task_context_with_frozen_inputs(
                    &mut wt,
                    hydration_prompt.as_deref(),
                    hydration_addendum.as_deref(),
                    &frozen_inputs,
                )?;
                if let Some(run) = enrichment {
                    run.write(std::path::Path::new(&wt.path))?;
                }
                if let Some(files) = recreated {
                    files.note_missing(&mut wt);
                }
                crate::worktree::ensure_hydration_excludes(&wt.path)?;
                crate::worktree::ensure_worktree_build_budget(&wt, &cfg)?;
                Ok::<_, String>((wt, worktree_version))
            })
            .await;

            let (wt, expected_worktree_version) = match updated {
                Ok(Ok(made)) => made,
                Ok(Err(msg)) => {
                    if !msg.starts_with("internal_doc_input_refused:")
                        || self.claim_hydration_refusal_log(&task_id)
                    {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task {task_id}: {msg}: worktree not ready");
                    }
                    return Some(msg);
                }
                Err(join_err) => {
                    let msg = format!("worktree readiness check crashed: {join_err}");
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: {msg}");
                    return Some(msg);
                }
            };
            let worktree_json = match serde_json::to_string(&wt) {
                Ok(json) => json,
                Err(e) => return Some(format!("serialize worktree for {task_id}: {e}")),
            };
            maybe_interfere_worktree_cas(self.store.as_ref(), &task_id);
            match self.store.set_worktree(
                &task_id,
                &worktree_json,
                expected_worktree_version,
                now_ms(),
            ) {
                Ok(WorktreeCasOutcome::Applied { .. }) => return None,
                Ok(WorktreeCasOutcome::Lost { current }) if attempt == 0 => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] worktree revival for {task_id} lost version claim at {current}; retrying once from a fresh read"
                    );
                }
                Ok(WorktreeCasOutcome::Lost { current }) => {
                    return Some(format!(
                        "worktree_not_ready: revival lost its worktree version claim twice (current version {current}); retryable"
                    ));
                }
                Err(e) => return Some(format!("persist worktree for {task_id}: {e}")),
            }
        }
        Some(
            "worktree_not_ready: revival could not persist a stable worktree version; retryable"
                .to_string(),
        )
    }
}
