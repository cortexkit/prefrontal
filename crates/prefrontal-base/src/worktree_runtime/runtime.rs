//! Runtime declarations physically owned by the WORKTREE behavior family.
//!
//! The method macro expands in the runtime and calls the checkout functions in
//! `crate::checkouts`.

#[path = "reclaim_pass.rs"]
mod reclaim_pass;
#[path = "task_log_claim.rs"]
mod task_log_claim;
#[cfg(any(test, feature = "test-support"))]
pub use crate::worktree::release_signal::{
    notify_worktree_op_release_for_test, worktree_op_release_signal_for_test,
};

#[macro_export]
macro_rules! worktree_runtime_methods {
    () => {
/// Apply the resolved `worktrees` config block.
    /// Applied once at boot, then read (cloned) by each mason launch.
    fn worktree_runtime_set_worktrees_config_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let cfg = self.admit_worktrees_config(&params)?;
        *self.core_ctx.worktrees.lock().expect("worktrees poisoned") = cfg;
        // Persist the raw params: a module restart rehydrates this instead of reverting
        // to defaults until a plugin instance happens to re-push.
        if let Err(e) = self
            .store
            .save_module_config("worktrees", &params.to_string(), now_ms())
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: worktrees config persist failed: {e}");
        }
        Ok(json!({ "ok": true }))
    }

/// The one admission for a worktrees config row, shared by the wire op and the
    /// boot rehydrate so a stored row is never applied under a rule the op would
    /// refuse today. The pool block admits exactly the snake_case keys the schema
    /// names; `WorktreesConfig::from_json` also reads camelCase aliases, and a
    /// stored `slotMaxAgeMs` replayed past this check set the pool TTL to a
    /// value the op had never admitted.
    pub fn admit_worktrees_config(
        &self,
        params: &Value,
    ) -> Result<crate::worktree::WorktreesConfig, ManagerOpError> {
        let config = params.get("worktrees").unwrap_or(params);
        if let Some(pool) = config.get("pool") {
            let Some(pool) = pool.as_object() else {
                return Err(ManagerOpError::invalid(
                    "worktrees.pool must be an object when provided",
                ));
            };
            for key in pool.keys() {
                if !matches!(
                    key.as_str(),
                    "enabled" | "size" | "slot_max_age_ms" | "load_threshold_1m"
                ) {
                    return Err(ManagerOpError::invalid(format!(
                        "unknown worktrees.pool key: {key}"
                    )));
                }
            }
        }
        let mut cfg = crate::worktree::WorktreesConfig::from_json(Some(config));
        cfg.absolutize_root(&self.core_ctx.project_root).map_err(|error| ManagerOpError { code: error.code, message: error.message })?;
        Ok(cfg)
    }

    /// One authority snapshot per pass: an outage is not a root removal and must
    /// never turn into permission to adopt, refill, or delete worktrees.
    pub async fn pool_roots(&self) -> Option<HashMap<String, PoolRoot>> {
        let _step = worktree_timing::Step::enter("worktree_pool_roots");
        let consumer = self.core_ctx.projects_consumer.load();
        let Ok(Ok(snapshot)) =
            worktree_timing::measure_async("worktree_registry", tokio::time::timeout(Duration::from_secs(3), consumer.enumerate())).await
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
            worktree_timing::measure("worktree_root_policy", || crate::task_lifecycle::launch_admission::remember_root_approval_policy(
                &self.store, &project.project_id, &scope, now_ms(),
            )).ok()?;
            let paths = project.root_records.as_ref().map(|records| {
                records.iter().map(|record| record.root.clone()).collect::<Vec<_>>()
            }).unwrap_or(project.roots);
            for root in paths {
                let _folder = $crate::worktree_runtime::janitor::project_io::enter(&root);
                let gated = worktree_timing::measure("worktree_root_policy", || crate::task_lifecycle::launch_admission::root_admission_is_sticky(
                    &self.store, &root, Some(&project.project_id),
                )).ok()?;
                let record = project.root_records.as_ref()
                    .and_then(|records| records.iter().find(|record| record.root == root));
                // Single-root projects keep launch admission's approval exemption;
                // explicit revocation still drains a pool. Multi-root and formerly
                // multi-root projects require the complete bound approval record.
                let binding = record.filter(|record| {
                    record.identity == Some(crate::projects_consumer::RootIdentity::Bound)
                        && record.registration_epoch.as_ref().is_some_and(|epoch| !epoch.is_empty())
                        && if gated {
                            record.has_bound_approval()
                        } else {
                            record.approval.as_ref().is_none_or(|approval| approval.state == "approved")
                        }
                })
                    .and_then(|record| {
                        let (common_dir, incarnation) =
                            worktree_timing::measure("worktree_root_identity", || crate::task_lifecycle::launch_admission::read_checkout_identity(&root)).ok()?;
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
                let eligible = binding.is_some()
                    || (!gated && project.root_records.is_none());
                let owner = PoolRoot { project_id: project.project_id.clone(), root: root.clone(), binding, eligible };
                if roots.insert(root, owner).is_some() {
                    // Conflicting project owners cannot share a repository pool.
                    return None;
                }
            }
        }
        Some(roots)
    }

pub async fn acquire_pool_worktree(
        &self,
        task: &ManagerTaskRecord,
        planned: &crate::worktree::TaskWorktree,
        cfg: &crate::worktree::WorktreesConfig,
        task_guard: WorktreeOpGuard,
        launch: &crate::worktree::LaunchMemo,
    ) -> Result<
        (
            Option<crate::worktree::TaskWorktree>,
            Option<WorktreeOpGuard>,
        ),
        WorktreeMaterializeError,
    > {
        use $crate::checkouts::pool::pool_slot_matches_task;
        if !cfg.pool.enabled || cfg.pool.size <= 0 {
            return Ok((None, Some(task_guard)));
        }
        let Some(owner) = self.pool_roots().await
            .and_then(|mut roots| roots.remove(&planned.repo_root))
            .filter(|root| root.eligible) else {
            return Ok((None, Some(task_guard)));
        };
        let task_id = task.background_task_id.clone();
        let planned = planned.clone();
        let cfg = cfg.clone();
        let preflight = tokio::time::timeout(Duration::from_millis(750), async {
            let Ok(digest) = crate::worktree::hydration_config_digest(&cfg, &planned.repo_root) else {
                // An unreadable list rules out pool reuse, not the launch itself.
                return Ok(None);
            };
            let slots = self
                .store
                .list_worktree_pool_slots(Some(&planned.repo_root))
                .map_err(|e| ManagerOpError::store(format!("list pool slots: {e}")))?;
            let now = now_ms();
            let mut candidates = slots
                .into_iter()
                .filter(|slot| {
                    slot.state == WorktreePoolState::Ready
                        && pool_slot_matches_task(slot, &planned, &owner)
                        && slot.hydration_config_digest.as_deref() == Some(digest.as_str())
                        && slot.last_verified_at.is_none_or(|verified| {
                            now.saturating_sub(verified) <= cfg.pool.slot_max_age_ms
                        })
                })
                .collect::<Vec<_>>();
            candidates.sort_by_key(|slot| std::cmp::Reverse(slot.last_verified_at.unwrap_or(0)));
            let Some(slot) = candidates.into_iter().next() else {
                return Ok::<Option<(WorktreePoolRecord, String)>, ManagerOpError>(None);
            };
            let slot_for_check = slot.clone();
            let planned_for_check = planned.clone();
            let checked = tokio::task::spawn_blocking(move || {
                crate::worktree::pool_checkout_preflight(
                    &planned_for_check.repo_root,
                    &slot_for_check.path,
                    &slot_for_check.branch,
                    &planned_for_check.branch,
                )
            })
            .await
            .map_err(|e| ManagerOpError::store(format!("pool preflight join: {e}")))?;
            let Ok(expected_pool_sha) = checked else {
                // An unusable or stale slot is ignored; because no database claim was made, launch
                // safely falls back to creating the ordinary task worktree.
                return Ok(None);
            };
            Ok(Some((slot, expected_pool_sha)))
        })
        .await;
        let Some((slot, expected_pool_sha)) = (match preflight {
            Ok(Ok(candidate)) => candidate,
            Ok(Err(error)) => return Err(error.into()),
            Err(_) => return Ok((None, Some(task_guard))),
        }) else {
            return Ok((None, Some(task_guard)));
        };

        // Record the live launch before changing the database row. Keep that record until the task
        // and pool rows are committed together, or until recovery becomes responsible for the path.
        let Some(claim) = self.checkout_slots.claim_pool_acquire(slot.pool_id) else {
            return Ok((None, Some(task_guard)));
        };
        let Some(slot_guard) = self.checkout_slots.claim_pool_slot(slot.pool_id) else {
            drop(claim);
            return Ok((None, Some(task_guard)));
        };
        let intent = json!({
            "task_id": task_id,
            "target_task_branch": planned.branch,
            "expected_pool_branch": slot.branch,
            "expected_pool_sha": expected_pool_sha,
            "expected_base_sha": planned.checkout_sha(),
            "task_worktree_version": task.worktree_version,
        })
        .to_string();
        let claimed = self
            .store
            .claim_worktree_pool_acquire(slot.pool_id, slot.row_version, &intent, now_ms())
            .map_err(|e| ManagerOpError::store(format!("claim pool slot: {e}")))?;
        let WorktreePoolCasOutcome::Applied { row_version: claimed_version } = claimed else {
            drop(claim);
            return Ok((None, Some(task_guard)));
        };
        let repo_root = planned.repo_root.clone();
        let path = slot.path.clone();
        let pool_branch = slot.branch.clone();
        let target_branch = planned.branch.clone();
        let expected_base = planned.checkout_sha().to_string();
        let launch_for_checkout = launch.clone();
        let mutation = tokio::task::spawn_blocking(move || {
            let _launch = launch_for_checkout.enter();
            let checkout = crate::worktree::prepare_pool_worktree_for_task(
                &repo_root,
                &path,
                &pool_branch,
                &target_branch,
                &expected_pool_sha,
                &expected_base,
            );
            (checkout, slot_guard, task_guard)
        })
        .await
        .map_err(|e| ManagerOpError::store(format!("pool checkout join: {e}")))?;
        let (checkout, slot_guard, task_guard) = mutation;
        if !self.checkout_slots.pool_claim_live(slot.pool_id)
        {
            // Recovery may have taken ownership while the blocking git command was still running.
            // This late completion only releases its task and slot locks; it performs no later update
            // or cleanup that could race the recovery owner.
            return Err(WorktreeMaterializeError::Retry(ManagerOpError::store(
                "pool acquire claim was dropped during mutation",
            )));
        }
        let id = match checkout {
            Ok(id) => id,
            Err(crate::worktree::PoolCheckoutError::Mutation(error)) => {
                return Err(ManagerOpError::store(format!("pool checkout: {error}")).into());
            }
            Err(crate::worktree::PoolCheckoutError::Refused(error)) => {
                // Checkout conversion never started. Keep the suspect slot out of circulation and
                // return the task guard so the caller can create its ordinary checkout.
                let result = self.store.transition_worktree_pool(slot.pool_id, claimed_version,
                    WorktreePoolState::Acquiring, WorktreePoolState::Quarantined, now_ms())
                    .map_err(|e| ManagerOpError::store(format!("quarantine refused pool slot: {e}")))?;
                if matches!(result, WorktreePoolCasOutcome::Lost { .. }) {
                    return Err(WorktreeMaterializeError::Retry(ManagerOpError::store(format!("pool checkout refusal lost its claim: {error}"))));
                }
                return Ok((None, Some(task_guard)));
            }
        };
        let mut adopted = planned.clone();
        adopted.path.clone_from(&slot.path);
        adopted.git_admin_id = Some(id);
        adopted.pending_create = false;
        adopted.hydration_pending = false;
        adopted.hydrated_paths.clear();
        adopted.hydration_errors.clear();
        let adopted_json = serde_json::to_string(&adopted)
            .map_err(|e| ManagerOpError::store(format!("serialize adopted worktree: {e}")))?;
        let adoption = self
            .store
            .adopt_worktree_pool_slot(
                &task_id,
                task.worktree_version,
                &planned.path,
                &adopted_json,
                slot.pool_id,
                claimed_version,
                now_ms(),
            )
            .map_err(|e| ManagerOpError::store(format!("adopt pool slot: {e}")))?;
        match adoption {
            WorktreePoolAdoptionOutcome::Applied {
                task_worktree_version,
                ..
            } => {
                let config = $crate::worktree_runtime::service_items::settings_for_repository(&cfg, &planned.repo_root, &self.core_ctx.project_root);
                let branch = slot.branch.clone();
                let fallback = adopted.clone();
                let launch_for_hydration = launch.clone();
                let post_commit = tokio::task::spawn_blocking(move || {
                    let _launch = launch_for_hydration.enter();
                    let _slot_guard = slot_guard;
                    let _task_guard = task_guard;
                    let mut post = adopted;
                    let config = config.for_preparation(&post);
                    match crate::worktree::ensure_worktree_build_budget(&post, &config) {
                        Ok(()) => crate::worktree::hydrate_task_worktree(&mut post, &config),
                        Err(error) => post.hydration_errors.push(error),
                    }
                    let hydration_failed = crate::worktree::hydration_has_failures(&post);
                    if hydration_failed {
                        // The task already owns this directory. Record that cache preparation can be
                        // retried instead of giving ownership back after a successful transfer.
                        post.hydration_pending = true;
                    }
                    let label_cleanup = crate::worktree::delete_pool_branch(&post.repo_root, &branch);
                    (post, hydration_failed, label_cleanup)
                })
                .await;
                let (post, hydration_failed, label_cleanup) = match post_commit {
                    Ok(result) => result,
                    Err(error) => {
                        let mut pending = fallback;
                        pending.hydration_pending = true;
                        pending
                            .hydration_errors
                            .push(format!("post-adoption worktree join: {error}"));
                        (
                            pending,
                            true,
                            Err(crate::worktree::WorktreeError::Io(format!(
                                "post-adoption worktree join: {error}"
                            ))),
                        )
                    }
                };
                if let Ok(post_json) = serde_json::to_string(&post) {
                    match self.store.set_worktree(
                        &task_id,
                        &post_json,
                        task_worktree_version,
                        now_ms(),
                    ) {
                        Ok(WorktreeCasOutcome::Applied { .. }) => {}
                        Ok(WorktreeCasOutcome::Lost { current }) => eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] post-adoption hydration CAS lost for {task_id} at {current}"
                        ),
                        Err(error) => eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] post-adoption hydration persistence failed for {task_id}: {error}"
                        ),
                    }
                }
                if hydration_failed {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] post-adoption hydration is pending for {task_id}");
                }
                if let Err(error) = label_cleanup {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] pool label cleanup for {} failed: {error}",
                        slot.branch
                    );
                    let _ = self.store.record_worktree_pool_label_failure(
                        &planned.repo_root,
                        &error.to_string(),
                        now_ms(),
                    );
                }
                self.mark_pool_audit_due(&planned.repo_root);
                // Return the record produced by the final cache/configuration pass so the launch
                // tail uses the current hydration status when it sends the first prompt.
                adopted = post;
                drop(claim);
                Ok((Some(adopted), None))
            }
            WorktreePoolAdoptionOutcome::Lost {
                pool_row_version, ..
            } => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] pool adoption lost for {task_id} on slot {} (task v{} expected)",
                    slot.pool_id, task.worktree_version
                );
                // This path needs worktree.path to decide whether the lost slot is still
                // referenced; the slim repo-root projection is not enough.
                let referenced = self
                    .store
                    .list_worktree_owners()
                    .map(|tasks| {
                        tasks.into_iter().any(|candidate| {
                            let candidate = candidate.into_task_record();
                            parse_worktree(&candidate)
                                .is_some_and(|worktree| worktree.path == slot.path)
                        })
                    })
                    .unwrap_or(true);
                let cleaned = if referenced {
                    drop(slot_guard);
                    drop(task_guard);
                    false
                } else {
                    let repo_root = planned.repo_root.clone();
                    let path = slot.path.clone();
                    let branch = planned.branch.clone();
                    tokio::task::spawn_blocking(move || {
                        let _slot_guard = slot_guard;
                        let _task_guard = task_guard;
                        crate::worktree::discard_pool_worktree(&repo_root, &path, &branch).is_ok()
                    })
                    .await
                    .unwrap_or(false)
                };
                let expected_version = pool_row_version.unwrap_or(claimed_version);
                let next = if cleaned {
                    WorktreePoolState::Stale
                } else {
                    WorktreePoolState::Quarantined
                };
                let _ = self.store.transition_worktree_pool(
                    slot.pool_id,
                    expected_version,
                    WorktreePoolState::Acquiring,
                    next,
                    now_ms(),
                );
                self.mark_pool_audit_due(&planned.repo_root);
                drop(claim);
                Err(WorktreeMaterializeError::Retry(ManagerOpError::store(
                    "pool adoption lost; recovery reconciled the acquired directory",
                )))
            }
        }
    }

pub async fn worktree_runtime_materialize_pending_worktree(
        &self,
        task_id: &str,
    ) -> Result<WorktreeMaterialization, WorktreeMaterializeError> {
        use $crate::checkouts::make::{prepend_to_first_text, worktree_context_block};
        use $crate::checkouts::pool::PoolAcquireIntent;
        use $crate::checkouts::remove::maybe_interfere_worktree_cas;
        let Some(task_guard) = self.checkout_slots.claim(task_id, "initial worktree preparation") else {
            return Err(WorktreeMaterializeError::Retry(ManagerOpError::store(
                "another worktree operation is in progress for this task",
            )));
        };
        let mut preparation_guard = Some(task_guard);
        // Creation, hydration and preparation below run on several blocking
        // threads; this memo lets them share checks that one launch repeats.
        let launch = crate::worktree::LaunchMemo::new();
        let task = self.store.get_task(task_id).map_err(|e| {
            WorktreeMaterializeError::Retry(ManagerOpError::store(format!(
                "read task for worktree create: {e}"
            )))
        })?;
        let Some(mut task) = task else { return Ok(WorktreeMaterialization::default()) };
        self.work.revalidate_task_root(&task).await.map_err(WorktreeMaterializeError::Retry)?;
        let Some(mut worktree) = parse_worktree(&task) else {
            return Ok(WorktreeMaterialization::default());
        };

        let attachments = worktree.pending_create
            .then(|| crate::task_lifecycle::work_attachments::recorded_list(&task))
            .flatten()
            .filter(|list| list.as_array().is_none_or(|paths| !paths.is_empty()));
        let unstarted = task.started_at.is_none() && task.session_id.is_none();
        if worktree.pending_create {
            let cfg = self.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
            // Pool adoption saves pending_create: false before attachments are copied.
            // A cold checkout keeps it true until preparation finishes, so restarting
            // between checkout and copy does not lose the attachments.
            let (acquired, returned_task_guard) = if attachments.is_some() {
                (None, preparation_guard.take())
            } else {
                self.acquire_pool_worktree(&task, &worktree, &cfg, preparation_guard.take().expect("initial worktree guard"), &launch)
                    .await?
            };
            if let Some(adopted) = acquired {
                worktree = adopted;
            } else {
                // A pool slot whose acquire intent references THIS task means a transfer
                // is mid-flight or awaiting recovery: the recovery dispatcher owns the
                // directory and branch, and cold creation would either collide with the
                // task branch the conversion already created (terminal failure) or fork
                // it. Retry so the launch waits for recovery to adopt or recycle.
                let transfer_pending = self
                    .store
                    .list_worktree_pool_slots(Some(&worktree.repo_root))
                    .map_err(|error| {
                        WorktreeMaterializeError::Retry(ManagerOpError::store(format!(
                            "read pool transfers before cold creation: {error}"
                        )))
                    })?
                    .into_iter()
                    .any(|slot| {
                        matches!(
                            slot.state,
                            WorktreePoolState::Acquiring
                                | WorktreePoolState::QuarantinedPendingGuard
                        ) && slot.acquire_intent_json.as_deref().is_some_and(|intent| {
                            serde_json::from_str::<PoolAcquireIntent>(intent)
                                .is_ok_and(|intent| intent.task_id == task_id)
                        })
                    });
                if transfer_pending {
                    return Err(WorktreeMaterializeError::Retry(ManagerOpError::store(
                        "pool transfer for this task is pending recovery",
                    )));
                }
                if crate::worktree::branch_head_sha(&worktree.repo_root, &worktree.branch).is_some() {
                let current_item = self.store.work_item_for_execution(task_id)
                    .map_err(|error| WorktreeMaterializeError::Retry(ManagerOpError::store(error.to_string())))?;
                let owners = self.store.list_worktree_owners()
                    .map_err(|error| WorktreeMaterializeError::Retry(ManagerOpError::store(error.to_string())))?;
                for owner in owners {
                    let owner = owner.into_task_record();
                    let Some(previous) = parse_worktree(&owner) else { continue; };
                    if previous.repo_root != worktree.repo_root || previous.branch != worktree.branch { continue; }
                    let owner_item = self.store.work_item_for_execution(&owner.background_task_id)
                        .map_err(|error| WorktreeMaterializeError::Retry(ManagerOpError::store(error.to_string())))?;
                    if owner.background_task_id != task_id && (current_item.is_none() || current_item != owner_item) {
                        return Err(WorktreeMaterializeError::Terminal(format!("target task branch {} belongs to work item {} (execution {}), not {}", worktree.branch, owner_item.as_deref().unwrap_or("unlinked"), owner.background_task_id, current_item.as_deref().unwrap_or(task_id))));
                    }
                    if let Some(tip) = crate::worktree::branch_head_sha(&worktree.repo_root, &worktree.branch) {
                        worktree.checkout_sha = Some(tip);
                    }
                }
                }
                let task_guard = returned_task_guard.ok_or_else(|| {
                    WorktreeMaterializeError::Retry(ManagerOpError::store(
                        "worktree operation guard was lost before cold creation",
                    ))
                })?;
                worktree = crate::worktree_runtime::service_items::materialize_cold_launch(
                    cfg, worktree, launch.clone(), task_guard, unstarted,
                ).await?;
            }
            // Transferring a pool directory is the first worktree-record update. Read the row again
            // so prompt preparation uses its new version instead of retrying the old planned record.
            task = self
                .store
                .get_task(task_id)
                .map_err(|e| WorktreeMaterializeError::Retry(ManagerOpError::store(e.to_string())))?
                .ok_or_else(|| {
                    WorktreeMaterializeError::Retry(ManagerOpError::store(
                        "task vanished after worktree materialization",
                    ))
                })?;
        }

        if preparation_guard.is_none() {
            preparation_guard = self.checkout_slots.claim(task_id, "initial prerequisite preparation");
        }
        let preparation_guard = preparation_guard.ok_or_else(|| WorktreeMaterializeError::Retry(
            ManagerOpError::store("worktree operation won the preparation guard; retry launch")))?;
        // Use the same delivered settings for dependency hydration and preparation.
        let prepare_view = self.core_ctx.core_config.delivered_or_standalone(std::path::Path::new(&worktree.repo_root), &mut Default::default()).await;
        let cfg = $crate::worktree_runtime::service_items::settings_for_repository(&self.core_ctx.worktrees.lock().expect("worktrees poisoned"), &worktree.repo_root, &self.core_ctx.project_root);
        task.initial_prompt_json = task.initial_prompt_json.as_deref().map(|body|
            crate::worktree::record_hydration_inputs(&worktree.repo_root, body, task.prompt.as_deref()));
        let hydration_prompt = task.initial_prompt_json.clone();
        let hydration_addendum = task.prompt.clone();
        let frozen_inputs = crate::worktree_runtime::unrecorded_frozen_inputs(
            self.hydration_enrichment.as_deref(), &self.store, &self.core_ctx.projects_consumer,
            task_id, hydration_prompt.as_deref(),
        ).await.map_err(|error| WorktreeMaterializeError::Retry(ManagerOpError::store(error)))?;
        let continued_from = crate::worktree_runtime::service_items::continued_doc_source(hydration_prompt.as_deref());
        let previous_internal_docs = crate::worktree_runtime::service_items::find_retry_internal_docs_source(
            &self.store, &task, task_id, continued_from.as_deref(),
        ).map_err(WorktreeMaterializeError::Retry)?;
        // A started task with NULL internal_doc_launch_hashes_json has no known original
        // contents. Do not treat its current worker edits as copied-at-launch contents.
        let record_launch_hashes = task.started_at.is_none();
        let store = Arc::clone(&self.store);
        let retry_created_at = task.time_created;
        let prepared_result = tokio::task::spawn_blocking(move || {
            let _launch = launch.enter();
            let cleanup_worktree = worktree.clone();
            let prepared = (|| {
            let (mut hydration_prompt, mut hydration_skips) = crate::task_lifecycle::work_attachments::restore(
                &worktree, attachments.as_ref(), hydration_prompt, hydration_addendum.as_deref(),
            )?;
            worktree.bind_git_and_protect()
                .map_err(|e| format!("worktree_prepare_failed: {e}"))?;
            crate::worktree::ensure_worktree_build_budget(&worktree, &cfg)
                .map_err(|e| format!("worktree_prepare_failed: machine build budget: {e}"))?;
            let cfg = cfg.for_preparation_with_view(&worktree, prepare_view.as_ref());
            let worktree_include = crate::worktree::worktree_include::hydrate_for_launch(&mut worktree, &cfg);
            if continued_from.is_none() {
                hydration_skips.extend(crate::worktree::hydrate_task_context_with_frozen_inputs(
                    &mut worktree, hydration_prompt.as_deref(), hydration_addendum.as_deref(), &frozen_inputs,
                )?);
            }
            let mut carry_notice = None;
            let mut launch_hashes = crate::internal_docs::copied_launch_hashes(&worktree.path);
            let mut carried_paths = previous_internal_docs.as_ref().map(|_| Vec::new());
            if let Some((item_id, Some((previous, checkout)))) = previous_internal_docs {
                let (carried_hashes, notice) = match crate::worktree_runtime::service_items::load_retry_internal_docs(
                    &store, &item_id, &previous, &checkout, retry_created_at,
                )? {
                    Some(snapshot) => {
                        if continued_from.is_some() {
                            crate::worktree_runtime::service_items::validate_continued_doc_attachments(
                                &worktree, hydration_prompt.as_deref(), &snapshot,
                            )?;
                        }
                        crate::internal_docs::carry_retry_documents(snapshot, &worktree, &item_id)?
                    }
                    None => (Default::default(), Some(
                        "Previous execution worktree was reclaimed; its internal documents and scripts were not carried.".to_string(),
                    )),
                };
                carried_paths = Some(carried_hashes.keys().cloned().collect());
                launch_hashes.extend(carried_hashes);
                carry_notice = notice;
            }
            if continued_from.is_some() {
                crate::worktree_runtime::service_items::hydrate_continued_doc_inputs(
                    &mut worktree, &mut hydration_prompt, hydration_addendum.as_deref(),
                    carried_paths.as_deref(), &frozen_inputs, &mut hydration_skips, &mut launch_hashes,
                )?;
            }
            if record_launch_hashes { worktree.launch_hydration_omissions = hydration_skips.iter().map(|entry| entry.for_checkout_report()).collect(); }
            // Reads from the record whether the dependency install above failed.
            let preparation = crate::worktree::prepare::run_for_launch(&worktree, &cfg)?;
            crate::worktree::prepare::record_build_failure(&mut worktree, preparation.build_failure);
            let fact = WorktreeMaterialization::preparation_fact(
                preparation.fact, &hydration_skips, worktree_include.as_ref(), carry_notice.as_deref(),
            );
            // The guide is read from this worker's own worktree, so a multi-root launch
            // gets the guide of the root it runs in, at the worker's base commit.
            let guide = crate::worktree::worker_guide::render(std::path::Path::new(&worktree.path));
            let launch_hashes_json = if record_launch_hashes {
                Some(serde_json::to_string(&launch_hashes).map_err(|error| error.to_string())?)
            } else { None };
            let materialized = WorktreeMaterialization { carried_paths, worktree_include };
            Ok::<_, String>((worktree, fact, guide, launch_hashes_json, materialized, hydration_prompt))
            })();
            match prepared {
                Ok((worktree, fact, guide, hashes, materialized, prompt)) =>
                    Ok((worktree, fact, guide, hashes, materialized, preparation_guard, prompt)),
                Err(message) => Err(crate::worktree_runtime::service_items::cleanup_failed_launch_checkout(
                    &cleanup_worktree, unstarted, message,
                )),
            }
        }).await.map_err(|e| WorktreeMaterializeError::Terminal(format!("worktree_prepare_failed: {e}")))?;
        let (prepared, preparation_fact, worker_guide, launch_hashes_json, materialized, _preparation_guard, hydration_prompt) = match prepared_result {
            Ok(prepared) => prepared,
            Err(message) if message.starts_with("internal_doc_input_refused:") => {
                if self.claim_hydration_refusal_log(task_id) {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task {task_id}: {message}");
                }
                return Err(WorktreeMaterializeError::Refused(message));
            }
            Err(message) => return Err(WorktreeMaterializeError::Terminal(message)),
        };
        worktree = prepared;
        if let Some((total, kept)) = worker_guide.as_ref().and_then(|guide| guide.truncated) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] mason {task_id}: worker guide {} is {total} bytes; rendered the first {kept} bytes (cap {}) and cut the rest",
                crate::worktree::worker_guide::WORKER_GUIDE_PATH,
                crate::worktree::worker_guide::WORKER_GUIDE_CAP_BYTES,
            );
        }
        // Read the stored campaign constraints at launch, after scanning the brief for
        // files to hydrate. A queued slice uses the campaign's current stored text.
        let constraints = match (&hydration_prompt, &self.hydration_enrichment) {
            (Some(_), Some(enrichment)) => enrichment.campaign_constraints(&self.store, task_id),
            _ => Ok(None),
        };
        let initial_prompt = hydration_prompt.as_deref().map(|body| {
            crate::worktree::worker_guide::splice(
                body,
                worker_guide.as_ref().map(|guide| guide.section.as_str()),
                constraints.as_ref().ok().and_then(|text| text.as_deref()),
            )
        });
        let context = worktree_context_block(&worktree, &preparation_fact);
        let spliced_prompt = initial_prompt.map(|body| prepend_to_first_text(&body, &context));
        let worktree_json = serde_json::to_string(&worktree)
            .map_err(|e| WorktreeMaterializeError::Retry(ManagerOpError::store(e.to_string())))?;
        maybe_interfere_worktree_cas(self.store.as_ref(), task_id);
        match self
            .store
            .set_worktree_and_initial_prompt(
                task_id,
                &worktree_json,
                spliced_prompt.as_deref(),
                launch_hashes_json.as_deref(),
                task.worktree_version,
                now_ms(),
            )
            .map_err(|e| WorktreeMaterializeError::Retry(ManagerOpError::store(e.to_string())))?
        {
            WorktreeCasOutcome::Applied { .. } => {}
            WorktreeCasOutcome::Lost { current } => {
                return Err(WorktreeMaterializeError::Retry(ManagerOpError::store(
                    format!(
                        "worktree materialization lost its version claim (current version {current})"
                    ),
                )));
            }
        }
        if let Err(message) = constraints {
            if self.claim_worktree_warning_log(task_id, "campaignConstraintsLookupLogged") {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task {task_id}: could not read campaign constraints: {message}");
            }
        }
        Ok(materialized)
    }

fn cancel_abort_intent_ids(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<Vec<String>, ManagerOpError> {
        if task
            .session_id
            .as_deref()
            .is_some_and(|session| !session.is_empty())
        {
            return Ok(vec![run_scoped_finalization_ids(task).0]);
        }
        Ok(self
            .work.completed_create_session_id(&task.background_task_id)?
            .map(|session_id| {
                vec![format!(
                    "abort-orphan-{}-{session_id}",
                    task.background_task_id
                )]
            })
            .unwrap_or_default())
    }

fn cancel_abort_intents_allow_cleanup(&self, intent_ids: &[String]) -> bool {
        intent_ids.iter().all(|intent_id| {
            self.store
                .get_intent(intent_id)
                .ok()
                .flatten()
                .as_ref()
                .is_some_and(abort_intent_allows_cancel_cleanup)
        })
    }

/// Tell the parent head, once per task, that a terminal task's worktree was kept because it
    /// holds uncommitted changes its outcome does not release. The wake names the path and the dirty
    /// files; for an unsettled task it names the head action that releases the worktree, and for a
    /// settled one it says how to keep the files instead (never discard). The deterministic effect
    /// id is the "once": an existing intent under it means the wake was already sent or is in flight.
    async fn notify_parent_of_kept_worktree(
        &self,
        task_id: &str,
        wt: &crate::worktree::TaskWorktree,
        kept: KeptLeftovers,
    ) {
        use $crate::checkouts::preserve::{listed_leftover_paths, settled_leftover_instructions};
        let files = listed_leftover_paths(&kept.paths);
        let text = if kept.settled {
            // A settled delivery already has its recorded settlement and quality score; a
            // discard would replace both, so this wake only explains how to keep the files.
            system_reminder(&format!(
                "Background task {task_id} is settled (task outcome: {}), but its worktree at {} still holds uncommitted output that core did not hydrate there, so it was kept rather than deleted{}. Files: {files}. {}",
                kept.decision,
                wt.path,
                if kept.beyond_patch { ": it has changes that a patch can't carry" } else { "" },
                settled_leftover_instructions(&wt.branch)
            ))
        } else {
            system_reminder(&format!(
                "Background task {task_id} is finished (outcome: {}), but its worktree at {} still holds uncommitted changes, so it was kept rather than deleted. Dirty files: {files}. If nothing there is wanted, release it with work(action=\"discard\", id=\"{task_id}\"); that saves the changes as a patch under the task output directory and removes the worktree.",
                kept.decision, wt.path
            ))
        };
        self.notify_parent_of_worktree_retention(task_id, format!("worktree-kept-{task_id}"), text)
            .await;
    }

    /// A changed HEAD belongs to the task's head, not to core's service health. Use the same
    /// parent routing and deterministic intent identity as the kept-output notification.
    async fn notify_parent_of_worktree_head_mismatch(
        &self,
        task_id: &str,
        wt: &crate::worktree::TaskWorktree,
        error: &str,
    ) {
        let text = system_reminder(&format!(
            "Background task {task_id} is finished, but its worktree at {} is no longer on its recorded task branch {}. Prefrontal kept the worktree rather than saving its output on the wrong branch. {error} To release it, switch the worktree back to its task branch, or move its uncommitted files elsewhere. Prefrontal then removes it on its next cleanup pass.",
            wt.path, wt.branch
        ));
        self.notify_parent_of_worktree_retention(task_id, format!("worktree-head-mismatch-{task_id}"), text)
            .await;
    }

    /// A cancel, discard, or release kept the checkout because its uncommitted work could not
    /// be preserved first. `error` names the files; the effect id makes this one notice.
    async fn notify_parent_of_cancel_preservation_refusal(
        &self,
        task_id: &str,
        wt: &crate::worktree::TaskWorktree,
        error: &str,
    ) {
        let text = system_reminder(&format!(
            "Background task {task_id} was cancelled, discarded, or released, but core could not preserve the uncommitted files in its worktree at {} before removing it, so the worktree and its task branch {} were kept rather than deleted. {error} Once the files can be preserved (or are moved out), the next reclaim pass saves them under {} and removes the worktree.",
            wt.path,
            wt.branch,
            crate::worktree::reclaimed_delivery_ref(task_id)
        ));
        self.notify_parent_of_worktree_retention(
            task_id,
            format!("worktree-cancel-preservation-{task_id}"),
            text,
        )
        .await;
    }

    /// Stable source keys deduplicate retention notices across reclaim passes and restarts.
    async fn notify_parent_of_worktree_retention(&self, task_id: &str, effect_id: String, text: String) {
        let Ok(Some(task)) = self.store.get_task(task_id) else {
            return;
        };
        let Some(parent_session_id) = task
            .parent_session_id
            .as_deref()
            .filter(|session| !session.is_empty())
        else {
            return;
        };
        let Some(_) = parent_wake_provider_for_task(&task) else {
            return;
        };
        let (target_is_subagent, transport) =
            match self.classify_prompt_target(parent_session_id, Some(&task)) {
                Ok(target) => target,
                Err(error) => {
                    self.log_prompt_target_classification_skip(
                        "worktree preservation wake",
                        parent_session_id,
                        &error,
                    );
                    return;
                }
            };
        let mut payload = json!({
            "target_session_id": parent_session_id,
            "no_reply": false,
            "source_task_id": task_id,
            "worker_run": task.started_at.unwrap_or(task.time_created),
            "transport": transport,
            "target_is_subagent": target_is_subagent,
            "resolve_prompt_context": true,
            "parts": [{ "type": "text", "text": text }],
        });
        if let Some(agent) = task.parent_agent.as_deref() {
            payload["agent"] = json!(agent);
        }
        crate::inbox::family_f::post(self.store.as_ref(), "worktree_retention_notice", &effect_id,
            Some(task_id), parent_session_id, &payload, now_ms());
    }

    /// Health refreshes retain preservation rows, so reconcile them even when the disk walk
    /// no longer admits the directory (for example, after removal or fresh checkout activity).
    async fn worktree_runtime_reconcile_preservation_failures(&self) {
        use $crate::checkouts::preserve::clear_worktree_preservation_failure;
        let failures = self.health_store_snapshot
            .lock()
            .expect("health snapshot poisoned")
            .worktree_preservation_failures.clone();
        for failure in failures {
            let folder = $crate::worktree_runtime::janitor::project_io::enter(&failure.path);
            if let Some(witness) = &failure.owner_wait_witness {
                // The owner wait watches one leftover file. Once it is gone, the full
                // preservation check runs again: it reclaims the checkout, or picks
                // another leftover that still blocks reclaim to watch.
                if matches!(Path::new(&failure.path).join(witness).symlink_metadata(), Err(error) if matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory))
                    || work_item_releases_untracked(self.store.as_ref(), &failure.task_id)
                {
                    clear_worktree_preservation_failure(&self.health_store_snapshot, &failure.task_id);
                }
                continue;
            }
            if matches!(Path::new(&failure.path).try_exists(), Ok(false)) {
                clear_worktree_preservation_failure(&self.health_store_snapshot, &failure.task_id);
                continue;
            }
            if failure.error_code != Some("worktree_head_mismatch") {
                continue;
            }
            let Ok(Some(task)) = self.store.get_task(&failure.task_id) else {
                continue;
            };
            let Some(wt) = parse_worktree(&task) else {
                continue;
            };
            if !prefrontal_process::paths_equal(Path::new(&wt.path), Path::new(&failure.path)) {
                clear_worktree_preservation_failure(&self.health_store_snapshot, &failure.task_id);
                continue;
            }
            drop(folder);
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&wt.repo_root);
            let Some(guard) = self
                .checkout_slots
                .claim(&failure.task_id, "preservation revalidation")
            else {
                continue;
            };
            let snapshot = Arc::clone(&self.health_store_snapshot);
            let task_id = failure.task_id.clone();
            let worktree = wt.clone();
            let checked = tokio::task::spawn_blocking(move || {
                let _guard = guard;
                let result = crate::worktree::require_worktree_branch_ready(
                    &worktree, "preserve and reclaim the inactive worktree",
                );
                if result.is_ok() {
                    clear_worktree_preservation_failure(&snapshot, &task_id);
                }
                result
            }).await;
            if let Ok(Err(error)) = checked {
                if error.code == "worktree_head_mismatch" {
                    self.notify_parent_of_worktree_head_mismatch(
                        &failure.task_id, &wt, &error.to_string(),
                    ).await;
                }
            }
        }
    }

/// Schedule destructive cancel cleanup only after every runner abort is known settled. An empty
    /// intent list means the task never started and therefore has no worker that can race teardown.
    fn worktree_runtime_schedule_finalized_cancel_worktree_cleanup(
        &self,
        task_id: &str,
        known_abort_intent_ids: Option<&[String]>,
    ) -> bool {
        let Ok(Some(task)) = self.store.get_task(task_id) else {
            return false;
        };
        if task.finalized_at.is_none() || task.terminal_reason.as_deref() != Some("cancelled") {
            return false;
        }
        if worktree_cleanup_started(&task) {
            return true;
        }
        let Some(worktree) = parse_worktree(&task) else {
            return false;
        };
        let abort_intent_ids = match known_abort_intent_ids {
            Some(ids) => ids.to_vec(),
            None => match self.cancel_abort_intent_ids(&task) {
                Ok(ids) => ids,
                Err(_) => return false,
            },
        };
        if !abort_intent_ids.is_empty()
            && !self.cancel_abort_intents_allow_cleanup(&abort_intent_ids)
        {
            return false;
        }
        self.schedule_worktree_removal(task_id, worktree, task.worktree_version, true, "discarded");
        true
    }

fn worktree_runtime_continue_cancel_worktree_cleanup_after_abort(&self, intent: &EffectIntent) {
        if intent.effect_type != "abort_session" {
            return;
        }
        let Ok(Some(settled)) = self.store.get_intent(&intent.effect_id) else {
            return;
        };
        if !abort_intent_allows_cancel_cleanup(&settled) {
            return;
        }
        let Some(task_id) = settled.task_id.as_deref() else {
            return;
        };
        self.schedule_finalized_cancel_worktree_cleanup(
            task_id,
            Some(std::slice::from_ref(&settled.effect_id)),
        );
    }

/// Remove a finalized/discarded worktree off the async worker pool. The intent and result are
    /// stored in `worktree_json`, allowing the reclaim cadence to retry crashes and partial cleanup.
    fn worktree_runtime_schedule_worktree_removal(
        &self,
        task_id: &str,
        wt: crate::worktree::TaskWorktree,
        expected_worktree_version: i64,
        delete_branch: bool,
        reason: &'static str,
    ) {
        #[cfg(any(test, feature = "test-support"))]
        crate::task_lifecycle::closeout_ordering::scheduled(task_id);
        self.worktree_runtime_schedule_worktree_removal_at(task_id, wt, expected_worktree_version, delete_branch, reason, now_ms(), false);
    }

    fn worktree_runtime_schedule_worktree_removal_at(
        &self, task_id: &str, wt: crate::worktree::TaskWorktree,
        expected_worktree_version: i64, delete_branch: bool, reason: &'static str, now: i64,
        resume_branch_cleanup: bool,
    ) {
        use $crate::checkouts::log::{
            log_changeable_worktree_reclaim_refusal, log_row_driven_reclaim_admission,
        };
        use $crate::checkouts::pool::reclaim_pool_owner_records;
        use $crate::checkouts::reclaim::{settled_merged_ref_for_task, worktree_retained_for_task};
        use $crate::checkouts::remove::persist_worktree_cleanup_intent;
        let task = self.store.get_task(task_id).ok().flatten();
        if task.as_ref().is_some_and(|task| worktree_retained_for_task(self.store.as_ref(), task, now)) {
            return;
        }
        let review_grace_ms = self.core_ctx.worktrees.lock().expect("worktrees poisoned").review_grace_ms;
        let pool_owners = reclaim_pool_owner_records(self.store.as_ref(), task_id, Path::new(&wt.path), now, review_grace_ms);
        let retry_attempt = if reason.ends_with("-retry") {
            let settled_ref = settled_merged_ref_for_task(self.store.as_ref(), task_id);
            let Some(attempt) = crate::worktree_runtime::reclaim_retry::Attempt::begin(
                Path::new(&wt.path), Some(&wt), task_id,
                crate::worktree_runtime::reclaim_retry::task_state(task.as_ref(), settled_ref.as_deref()),
                settled_ref, now, crate::worktree_runtime::reclaim_retry::Leg::Finalized,
            ) else { return; };
            if let Err(refusal) = pool_owners {
                *attempt.refusal_handle().lock().unwrap_or_else(|e| e.into_inner()) = "pool_owner_check_failed".into();
                log_changeable_worktree_reclaim_refusal(Path::new(&wt.path), Some(task_id), &refusal);
                return;
            }
            if let Some(task) = task.as_ref() {
                log_row_driven_reclaim_admission(task, &wt, now);
            }
            Some(attempt)
        } else {
            if pool_owners.is_err() { return; }
            None
        };
        let store = &self.store;
        let task_id = task_id.to_string();
        let validate_integration = reason.starts_with("finalized");
        // Persist the version fence before either cache disposal or removal is scheduled.
        let Some(intent_version) = persist_worktree_cleanup_intent(
            store.as_ref(),
            &task_id,
            &wt,
            expected_worktree_version,
            validate_integration,
            now_ms(),
        ) else {
            return;
        };
        let Some(cleanup_run) = store.get_task(&task_id).ok().flatten() else { return; };
        self.schedule_terminal_worktree_cache_purge(&task_id);
        self.worktree_runtime_spawn_worktree_removal(
            ScheduledWorktreeRemoval {
                task_id, wt, intent_version, cleanup_run, delete_branch, validate_integration, reason, resume_branch_cleanup,
            },
            retry_attempt,
            now,
        );
    }

    fn worktree_runtime_spawn_worktree_removal(
        &self, run: ScheduledWorktreeRemoval,
        retry_attempt: Option<crate::worktree_runtime::reclaim_retry::Attempt>,
        now: i64,
    ) {
        use $crate::checkouts::log::note_scheduled_cleanup_deferral;
        use $crate::checkouts::reclaim::persist_identity_reclaim_refusal;
        #[cfg(any(test, feature = "test-support"))]
        use $crate::checkouts::remove::record_scheduled_worktree_removal;
        use $crate::checkouts::remove::{
            persist_worktree_cleanup_result, run_bounded_worktree_removal, worktree_removal_permits,
            WORKTREE_BUSY_RETRY_WINDOW_MS,
        };
        // The blocking cleanup worker cannot send the parent wake for a kept worktree through
        // the runtime's dispatch path, so it records the kept-worktree details in `kept_slot`
        // and this async task sends the wake after the worker returns.
        let ScheduledWorktreeRemoval {
            task_id, wt, intent_version, cleanup_run, delete_branch, validate_integration, reason, resume_branch_cleanup,
        } = run;
        let ops = self.checkout_slots.clone();
        let store = Arc::clone(&self.store);
        let runtime = self.clone();
        #[cfg(any(test, feature = "test-support"))]
        let watched_task_id = task_id.clone();
        let removal = tokio::spawn(async move {
            let retry_refusal = Some(retry_attempt.as_ref().map(|attempt| attempt.refusal_handle())
                .unwrap_or_else(|| Arc::new(Mutex::new(String::new()))));
            let removal_failed = retry_attempt.as_ref().map(|attempt| attempt.removal_failed_handle());
            let _retry_attempt = retry_attempt;
                if resume_branch_cleanup || !git_free_reclaim_candidate(Path::new(&wt.path), Some(&wt)) {
                    use crate::execution_binding::RemovalKind;
                    let config = runtime.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
                    let kind = if crate::worktree_reclaim::git_link_is_broken(Path::new(&wt.path)) {
                        if let Err(refusal) = crate::worktree_reclaim::admit_broken_checkout(&config, &task_id, &wt, Path::new(&wt.path)) {
                            persist_identity_reclaim_refusal(store.as_ref(), &task_id, &wt, intent_version, &refusal, now_ms());
                            return;
                        }
                        RemovalKind::MissingRegistration
                    } else if resume_branch_cleanup { RemovalKind::RemainingBranch } else { RemovalKind::Checkout };
                    if let Err(refusal) = crate::execution_binding::verify_removal(runtime.projects_consumer(), Arc::clone(&store), &config, &task_id, &wt, kind).await {
                        note_scheduled_cleanup_deferral(&wt.path, retry_refusal.as_deref(), refusal.code);
                        persist_identity_reclaim_refusal(store.as_ref(), &task_id, &wt, intent_version, &refusal, now_ms());
                        return;
                    }
                }
            let deadline = Instant::now() + Duration::from_millis(WORKTREE_BUSY_RETRY_WINDOW_MS as u64);
            loop {
                let wt_try = wt.clone();
                let retry_refusal_try = retry_refusal.clone();
                // Set only where the removal itself failed; every other early return is a
                // deferral that the next reclaim pass retries without a backoff.
                let removal_failed_try = removal_failed.clone();
                let store_try = Arc::clone(&store);
                let task_id_try = task_id.clone();
                let kept_slot: Arc<Mutex<Option<KeptLeftovers>>> = Arc::new(Mutex::new(None));
                let kept_try = Arc::clone(&kept_slot);
                // Like `kept_slot`: the owner notice for a checkout kept because its cancel
                // preservation failed is sent after the blocking worker returns.
                let refused_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
                let refused_try = Arc::clone(&refused_slot);
                let identity_consumer = runtime.projects_consumer();
                let config = runtime.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
                let cleanup_run = cleanup_run.clone();
                // Wait for a removal slot before claiming the task's op slot, so a removal
                // queued behind others never holds its task busy while it waits.
                let attempt = run_bounded_worktree_removal(
                    worktree_removal_permits(),
                    || ops.claim(&task_id, "worktree removal"),
                    move |guard| {
                        let _guard = guard;
                        Self::worktree_runtime_remove_worktree_held(
                            &store_try,
                            ScheduledWorktreeRemoval {
                                task_id: task_id_try, wt: wt_try, intent_version, cleanup_run,
                                delete_branch, validate_integration, reason, resume_branch_cleanup,
                            },
                            retry_refusal_try, removal_failed_try, kept_try, refused_try,
                            identity_consumer, config,
                        )
                    },
                )
                .await;
                if let Some(acted) = attempt {
                    let _acted = acted.unwrap_or_else(|join| {
                        if let Some(flag) = &removal_failed {
                            flag.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                        let error = format!("cleanup worker join failed: {join}");
                        persist_worktree_cleanup_result(
                            store.as_ref(),
                            &task_id,
                            &wt,
                            intent_version,
                            Some(&error),
                            None,
                            validate_integration,
                            now_ms(),
                        );
                        true
                    });
                    let kept = kept_slot.lock().expect("kept worktree slot poisoned").take();
                    if let Some(kept) = kept {
                        runtime
                            .notify_parent_of_kept_worktree(&task_id, &wt, kept)
                            .await;
                    }
                    let refused = refused_slot.lock().expect("refused worktree slot poisoned").take();
                    if let Some(error) = refused.filter(|error| !error.starts_with("worktree_head_mismatch:")) {
                        runtime
                            .notify_parent_of_cancel_preservation_refusal(&task_id, &wt, &error)
                            .await;
                    }
                    if let Some(error) = store.get_task(&task_id).ok().flatten()
                        .and_then(|task| worktree_cleanup_value(&task, "cleanupError"))
                        .and_then(|value| value.as_str().map(str::to_string))
                    {
                        if error.starts_with("worktree_head_mismatch:") {
                            runtime.notify_parent_of_worktree_head_mismatch(&task_id, &wt, &error).await;
                        } else if error.starts_with("worktree_operation_in_progress:") {
                            runtime.notify_parent_of_worktree_retention(&task_id, format!("worktree-git-operation-{task_id}"),
                                format!("Background task {task_id} is finished, but its worktree at {} is in the middle of a Git operation, so prefrontal kept it. Finish or abort that operation (for example `git cherry-pick --abort`), and prefrontal removes the worktree on its next cleanup pass. {error}", wt.path)).await;
                        }
                    }
                    if retry_refusal.as_ref().is_some_and(|value| value.lock().unwrap().starts_with("live process")) {
                        if let Some((key, text)) = crate::worktree_runtime::activity::live_holder_notice(store.as_ref(), &task_id, &wt.path, now).await {
                            runtime.notify_parent_of_worktree_retention(&task_id, key, text).await;
                        }
                    }
                    return;
                }
                // Wait only for another core operation to release its slot. No
                // identity or git probes repeat while that operation is active.
                // An actual bridge/validation refusal above ends this attempt.
                if Instant::now() >= deadline {
                    note_scheduled_cleanup_deferral(&wt.path, retry_refusal.as_deref(), "worktree operation slot is busy");
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        });
        #[cfg(any(test, feature = "test-support"))]
        record_scheduled_worktree_removal(&watched_task_id, removal);
        #[cfg(not(any(test, feature = "test-support")))]
        drop(removal);
    }

    // The caller retains the task operation guard until this synchronous worker returns.
    // The blocking worker can keep running after the async task awaiting it is cancelled.
    // Passing only required dependencies avoids retaining unrelated runtime connections and subscriptions.
    fn worktree_runtime_remove_worktree_held(
        store_try: &Arc<AlfonsoCoreStore>, run: ScheduledWorktreeRemoval,
        retry_refusal: Option<Arc<Mutex<String>>>,
        removal_failed: Option<Arc<std::sync::atomic::AtomicBool>>,
        kept_try: Arc<Mutex<Option<KeptLeftovers>>>,
        refused_try: Arc<Mutex<Option<String>>>,
        identity_consumer: Arc<dyn ProjectsConsumer>,
        config: crate::worktree::WorktreesConfig,
    ) -> bool {
        use $crate::checkouts::log::{
            log_reclaim_stop, log_removed_checkout_files, note_scheduled_cleanup_deferral,
        };
        use $crate::checkouts::pool::reclaim_pool_owner_records;
        use $crate::checkouts::preserve::{
            preserve_declared_artifacts_before_reclaim, preserve_scheduled_worktree_removal,
        };
        use $crate::checkouts::reclaim::persist_identity_reclaim_refusal;
        use $crate::checkouts::remove::{
            keep_finalized_mismatched_checkout, persist_scheduled_worktree_removal_result,
            persist_worktree_cleanup_result, read_scheduled_worktree_removal,
            reclaim_husk_after_git_failure,
        };
        let review_grace_ms = config.review_grace_ms;
        let ScheduledWorktreeRemoval {
            task_id: task_id_try, wt: wt_try, cleanup_run, delete_branch,
            validate_integration, reason, resume_branch_cleanup, ..
        } = run;
        let mark_removal_failed = || {
            if let Some(flag) = &removal_failed {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        };
        let Some((fresh, current_worktree)) = read_scheduled_worktree_removal(
            store_try.as_ref(), &task_id_try, &wt_try, &cleanup_run,
        ) else {
            note_scheduled_cleanup_deferral(&wt_try.path, retry_refusal.as_deref(), "task or checkout no longer meets cleanup preconditions");
            return true;
        };
        let intent_version = fresh.worktree_version;
        let wt_try = current_worktree;
        if resume_branch_cleanup && !matches!(Path::new(&wt_try.path).try_exists(), Ok(false)) {
            return false;
        }
        if keep_finalized_mismatched_checkout(store_try.as_ref(), &fresh, &wt_try, intent_version, &Default::default()).is_some() { return true; }
        if reclaim_pool_owner_records(store_try.as_ref(), &task_id_try, Path::new(&wt_try.path),
            now_ms(), review_grace_ms).is_err() {
            note_scheduled_cleanup_deferral(&wt_try.path, retry_refusal.as_deref(), "worktree ownership check failed");
            return true;
        }
        let broken = if crate::worktree_reclaim::git_link_is_broken(Path::new(&wt_try.path)) {
            match crate::worktree_reclaim::admit_broken_checkout(&config, &task_id_try, &wt_try, Path::new(&wt_try.path)) {
                Ok(candidate) => Some(candidate),
                Err(refusal) => {
                    persist_identity_reclaim_refusal(store_try.as_ref(), &task_id_try, &wt_try, intent_version, &refusal, now_ms());
                    return true;
                }
            }
        } else { None };
        let filesystem_only = !resume_branch_cleanup && (broken.is_some() || git_free_reclaim_candidate(Path::new(&wt_try.path), Some(&wt_try)));
        if !filesystem_only || broken.is_some() {
            use crate::execution_binding::RemovalKind;
            let kind = if broken.is_some() { RemovalKind::MissingRegistration } else if resume_branch_cleanup { RemovalKind::RemainingBranch } else { RemovalKind::Checkout };
            if let Err(refusal) = crate::execution_binding::verify_removal_sync(identity_consumer, Arc::clone(store_try), &config, &task_id_try, &wt_try, kind) {
                persist_identity_reclaim_refusal(store_try.as_ref(), &task_id_try, &wt_try, intent_version, &refusal, now_ms());
                return true;
            }
        }
        // A verification build has no task/bridge lease. Leave the cleanup
        // intent pending for the janitor rather than waiting here for the build.
        if crate::worktree_runtime::activity::skip_removal_if_in_use(Path::new(&wt_try.path), now_ms(), retry_refusal.as_deref()) {
            return true;
        }
        let teardown_guard =
            match crate::worktree::begin_worktree_teardown(&wt_try.path) {
                Ok(guard) => {
                    crate::worktree::teardown_refusal_log_throttle()
                        .lock()
                        .expect("teardown refusal log poisoned")
                        .clear(&wt_try.path);
                    guard
                }
                Err(e) => {
                    if let Some(refusal) = &retry_refusal { *refusal.lock().unwrap() = e.clone(); }
                    // Reclaim can reschedule a retained checkout, so an unchanged
                    // teardown refusal is logged once and
                    // then at most hourly with a count of the repeats in between.
                    let decision = crate::worktree::teardown_refusal_log_throttle()
                        .lock()
                        .expect("teardown refusal log poisoned")
                        .record(&wt_try.path, &e, now_ms());
                    if let Some(suppressed) = decision {
                        let repeats = if suppressed > 0 {
                            format!(
                                " ({suppressed} identical refusals since the last report were not logged)"
                            )
                        } else {
                            String::new()
                        };
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: worktree removal ({reason}) could not claim teardown for {}: {e}{repeats}",
                            wt_try.path
                        );
                    }
                    return false;
                }
            };
        if teardown_guard.is_some()
            && crate::worktree::is_worktree_bridge_alive(&wt_try.path)
        {
            if let Some(refusal) = &retry_refusal { *refusal.lock().unwrap() = "bridge_live".into(); }
            log_reclaim_stop(
                &wt_try.path,
                "bridge_live",
                &format!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: worktree removal ({reason}) deferred for {}: task bridge still has live handles",
                    wt_try.path
                ),
            );
            return false;
        }
        if filesystem_only && broken.is_none() && !git_free_reclaim_candidate(Path::new(&wt_try.path), Some(&wt_try)) {
            return false;
        }
        let run = ScheduledWorktreeRemoval {
            task_id: task_id_try.clone(), wt: wt_try.clone(), intent_version,
            cleanup_run: fresh, delete_branch, validate_integration, reason, resume_branch_cleanup,
        };
        let kept = (!filesystem_only).then(|| crate::worktree::KeptCheckout::observe(&wt_try));
        let clean_mismatch = !filesystem_only && !resume_branch_cleanup && run.cleanup_run.finalized_at.is_some()
            && crate::worktree::clean_mismatched_worktree(&wt_try);
        let Some((mut cleanup_version, kept_tip)) = preserve_scheduled_worktree_removal(
            store_try.as_ref(), &run, filesystem_only, clean_mismatch, &retry_refusal,
            &mark_removal_failed, &kept_try, &refused_try,
        ) else { return true; };
        if let Some(candidate) = broken.as_ref() {
            let record: Value = serde_json::from_str(run.cleanup_run.worktree_json.as_deref().unwrap_or("null")).unwrap_or(Value::Null);
            let action = if !validate_integration || work_item_releases_untracked(store_try.as_ref(), &task_id_try) {
                crate::worktree::UnregisteredCheckoutAction::Discard
            } else { crate::worktree::UnregisteredCheckoutAction::Preserve };
            match crate::worktree::unregistered_checkout_files(candidate, &wt_try, record["tipSha"].as_str(), &leftovers_output_dir(Some(&run.cleanup_run), &wt_try), action) {
                Ok(paths) => log_removed_checkout_files(&task_id_try, &paths),
                Err(error) => {
                    mark_removal_failed();
                    persist_worktree_cleanup_result(store_try.as_ref(), &task_id_try, &wt_try, cleanup_version, Some(&error), Some(&error), validate_integration, now_ms());
                    return true;
                }
            }
        }
        if reclaim_pool_owner_records(store_try.as_ref(), &task_id_try, Path::new(&wt_try.path),
            now_ms(), review_grace_ms).is_err() { return false; }
        if resume_branch_cleanup && !matches!(Path::new(&wt_try.path).try_exists(), Ok(false)) {
            return false;
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::task_lifecycle::closeout_ordering::before_removal(&task_id_try, &wt_try);
        let res = if let Some(candidate) = broken.as_ref() {
            if crate::worktree_reclaim::admit_broken_checkout(&config, &task_id_try, &wt_try, Path::new(&wt_try.path)).is_err() { return false; }
            crate::worktree::remove_unregistered_task_directory_after_teardown(candidate, Some(&wt_try.branch))
        } else if filesystem_only {
            if !git_free_reclaim_candidate(Path::new(&wt_try.path), Some(&wt_try)) { return false; }
            crate::worktree::remove_directory_after_teardown(&wt_try.path, None, None)
        } else {
            let Some(kept) = kept.map(|kept| kept.with_branch_tip(kept_tip)) else { return false; };
            if let Err(refusal) = crate::execution_binding::recheck_local(&wt_try) {
                persist_identity_reclaim_refusal(store_try.as_ref(), &task_id_try, &wt_try, cleanup_version, &refusal, now_ms());
                return true;
            }
            if !resume_branch_cleanup {
                preserve_declared_artifacts_before_reclaim(store_try.as_ref(), &task_id_try, &wt_try);
            }
            if clean_mismatch {
                if keep_finalized_mismatched_checkout(store_try.as_ref(), &run.cleanup_run, &wt_try, cleanup_version, &Default::default()).is_some() { return true; }
                crate::worktree::remove_clean_mismatched_worktree_after_teardown(&kept, &task_id_try, delete_branch)
            } else {
                crate::worktree::remove_kept_worktree_after_teardown(&kept, delete_branch)
            }
        };
        if !res.removed && !filesystem_only {
            if let Some(husk) = reclaim_husk_after_git_failure(
                store_try.as_ref(),
                &task_id_try,
                &wt_try,
                delete_branch,
                &mut cleanup_version,
                "worktree_cleanup",
                res.error.as_deref().unwrap_or_default(),
            ) {
                if husk.removed {
                    if let Some(husk_error) = husk.error.as_deref() {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: husk cleanup for {} removed the directory but reported: {}",
                            wt_try.path, husk_error
                        );
                    }
                    persist_worktree_cleanup_result(
                        store_try.as_ref(),
                        &task_id_try,
                        &wt_try,
                        cleanup_version,
                        None,
                        None,
                        validate_integration,
                        now_ms(),
                    );
                    return true;
                }
            }
        }
        persist_scheduled_worktree_removal_result(
            store_try.as_ref(), &run, filesystem_only, cleanup_version,
            res, &mark_removal_failed,
        )
    }

    pub fn worktree_runtime_schedule_terminal_worktree_cache_purge(&self, task_id: &str) -> Option<crate::worktree_runtime::cache_timer::TerminalCacheTimer> {
        self.worktree_runtime_schedule_terminal_worktree_cache_purge_with_initial_retry_delay(task_id, 1_000)
    }

    /// The scheduled cache purge retries after activity defers deletion; tests shorten that delay without skipping the retry.
    pub fn worktree_runtime_schedule_terminal_worktree_cache_purge_with_initial_retry_delay(
        &self,
        task_id: &str,
        initial_retry_delay_ms: u64,
    ) -> Option<crate::worktree_runtime::cache_timer::TerminalCacheTimer> {
        use $crate::checkouts::caches::{
            run_terminal_cache_pass, terminal_cache_windows,
            terminal_worktree_cache_purge_due_in_store, TerminalCachePurgeMode,
        };
        use $crate::checkouts::reclaim::{
            task_is_terminal_for_worktree_reclaim, worktree_resume_retention_active,
        };
        use $crate::checkouts::remove::WORKTREE_BUSY_RETRY_WINDOW_MS;
        use crate::worktree_runtime::cache_timer::{retry_until_idle, TimerRetry};
        let config = self.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
        if config.inactive_timeout_ms <= 0 { return None; }
        let task = terminal_cache_task(self.store.as_ref(), task_id, task_is_terminal_for_worktree_reclaim)?;
        let task_path = parse_worktree(&task)?.path;
        if !task_is_terminal_for_worktree_reclaim(&task) { return None; }
        let now = now_ms();
        let delay_ms = if terminal_worktree_cache_purge_due_in_store(self.store.as_ref(), &task, now, &config) {
            0
        } else {
            let (inactive, review) = terminal_cache_windows(self.store.as_ref(), &task, now, &config);
            let window = if task.task_state.as_deref() == Some("completed") { review } else { inactive };
            let mut due_at = task.completed_at.unwrap_or(0).max(task.time_updated).saturating_add(window);
            if task.public_state_token() == "interrupt" && worktree_resume_retention_active(self.store.as_ref(), &task, now, config.review_grace_ms) {
                due_at = due_at.max(task.completed_at.unwrap_or(task.time_updated).saturating_add(24 * 60 * 60_000));
            }
            due_at.saturating_sub(now).max(0)
        };
        let run_anchor = task.started_at.unwrap_or(task.time_created);
        let ops = self.checkout_slots.clone();
        let store = Arc::clone(&self.store);
        let worktrees = Arc::clone(&self.core_ctx.worktrees);
        let task_id = task_id.to_string();
        Some(self.terminal_cache_state.start_or_join(&task_id, run_anchor, retry_until_idle(
            delay_ms as u64, initial_retry_delay_ms, WORKTREE_BUSY_RETRY_WINDOW_MS, {
            let task_id = task_id.clone();
            move || {
                // Honor policy changes made while this timer was waiting.
                let config = worktrees.lock().expect("worktrees poisoned").clone();
                let (store, ops, task_id, task_path) = (Arc::clone(&store), ops.clone(), task_id.clone(), task_path.clone());
                async move {
                    run_terminal_cache_pass(config.clone(), move |mut pass| async move {
                        let Some(guard) = ops.claim(&task_id, "terminal cache purge") else {
                            crate::worktree_runtime::cache_diagnostics::record(&task_id, Path::new(&task_path), "operation", "operation_busy", "cache purge operation slot is occupied");
                            return Some(TimerRetry::OperationBusy);
                        };
                        pass.purge(guard, store, task_id, run_anchor, None, now_ms(), config, TerminalCachePurgeMode::Scheduled).0.retry.map(TimerRetry::Activity)
                    }).await.flatten()
                }
            }
        })))
    }

pub async fn worktree_runtime_sweep_evidence_candidates(
        &self,
        candidates: Vec<crate::disk_truth::EvidenceWorktreeCandidate>,
        now: i64,
    ) -> usize {
        use $crate::checkouts::reclaim::evidence_consult_lookup;
        use $crate::checkouts::remove::{
            cleanup_slot_busy, run_bounded_worktree_removal, worktree_removal_permits,
        };
        let _step = worktree_timing::Step::enter("worktree_evidence_removal");
        let mut reclaimed = 0_usize;
        // The reclaim pass must not wait behind a removal holding the one cleanup slot:
        // a large checkout can take minutes to delete. Skip while it's busy; the next
        // pass sweeps again.
        if cleanup_slot_busy() {
            return reclaimed;
        }
        for candidate in candidates {
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&candidate.path);
            let lookup = evidence_consult_lookup(self.store.as_ref(), &candidate);
            if crate::worktree_reclaim::admit_evidence_candidate(
                candidate.clone(),
                lookup,
                now,
            )
            .is_err()
            {
                continue;
            }
            let store = Arc::clone(&self.store);
            let consult_id = candidate.consult_id.clone();
            let removed = run_bounded_worktree_removal(
                worktree_removal_permits(),
                || self.checkout_slots.claim(&consult_id, "evidence reclaim"),
                move |guard| {
                let _guard = guard;
                let candidate = crate::disk_truth::revalidate_evidence_candidate(&candidate).ok()?;
                crate::worktree_reclaim::admit_evidence_candidate(
                    candidate.clone(),
                    evidence_consult_lookup(store.as_ref(), &candidate),
                    now,
                )
                .ok()?;
                match crate::worktree::probe_worktree_bridge_alive(
                    &candidate.path.to_string_lossy(),
                ) {
                    Ok(false) => {}
                    Ok(true) | Err(_) => return None,
                }
                let teardown_guard = match crate::worktree::begin_worktree_teardown(
                    &candidate.path.to_string_lossy(),
                ) {
                    Ok(Some(guard)) => guard,
                    Ok(None) | Err(_) => return None,
                };
                let candidate = match crate::disk_truth::revalidate_evidence_candidate(&candidate) {
                    Ok(candidate) => candidate,
                    Err(_) => return None,
                };
                if crate::worktree_reclaim::admit_evidence_candidate(
                    candidate.clone(),
                    evidence_consult_lookup(store.as_ref(), &candidate),
                    now,
                )
                .is_err()
                {
                    return None;
                }
                match crate::worktree::probe_worktree_bridge_alive(
                    &candidate.path.to_string_lossy(),
                ) {
                    Ok(false) => {}
                    Ok(true) | Err(_) => return None,
                }
                if crate::worktree_runtime::activity::skip_if_in_use(&candidate.path, now) {
                    return None;
                }
                let result = crate::worktree::remove_evidence_worktree_after_teardown(
                    &candidate.path,
                );
                drop(teardown_guard);
                result.removed.then_some(())
            })
            .await
            .and_then(Result::ok)
            .flatten()
            .is_some();
            reclaimed += usize::from(removed);
        }
        reclaimed
    }

pub async fn worktree_runtime_purge_terminal_candidate_caches(
        &self,
        candidates: &mut [crate::disk_truth::DiskTruthCandidate],
        now: i64,
    ) -> u64 {
        use $crate::checkouts::caches::{
            run_terminal_cache_pass, terminal_cache_sweep_due,
            terminal_worktree_cache_purge_due_in_store, TerminalCachePurgeMode,
            TERMINAL_CACHE_SWEEP_CHUNK,
        };
        use $crate::checkouts::preserve::worktree_preservation_waits_for_owner;
        use $crate::checkouts::reclaim::task_is_terminal_for_worktree_reclaim;
        use $crate::checkouts::remove::cleanup_slot_busy;
        let _step = worktree_timing::Step::enter("worktree_terminal_caches");
        // As for evidence: skip this pass's purge while a removal holds the cleanup slot,
        // rather than holding the whole reclaim pass behind it.
        if cleanup_slot_busy() {
            return 0;
        }
        let config = self.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
        let store = Arc::clone(&self.store);
        let ops = self.checkout_slots.clone();
        let row_cursor_slot = Arc::clone(&self.terminal_cache_state.row_cursor);
        let disk_cursor_slot = Arc::clone(&self.terminal_cache_state.disk_cursor);
        let projects = self.projects_consumer();
        let pass_candidates = candidates.to_vec();
        let health = Arc::clone(&self.health_store_snapshot);
        let Some((bytes, updated)) = run_terminal_cache_pass(config.clone(), move |mut pass| async move {
        let mut candidates = pass_candidates;
        let mut bytes_reclaimed = 0_u64;
        // The sweep also reads terminal task rows from the store: completion timers are lost on
        // restart, and finalized tasks or tasks whose checkout reclaim was deferred can still own
        // build output. A bounded page that rotates through the rows also reaches checkouts that
        // started as pre-warmed pool slots (`pool-N` paths), without scanning sibling folders.
        let row_cursor = row_cursor_slot.lock().expect("cache sweep cursor poisoned").clone();
        let rows = worktree_timing::measure("worktree_cache_rows", || store.terminal_worktree_cache_page(&row_cursor, TERMINAL_CACHE_SWEEP_CHUNK));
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
        let start = if candidates.is_empty() { 0 } else { *disk_cursor_slot.lock().expect("disk cache cursor poisoned") % candidates.len() };
        let mut disk_visited = 0;
        while disk_visited < TERMINAL_CACHE_SWEEP_CHUNK.min(candidates.len()) && !pass.exhausted() && pass.visited < disk_quota {
            let index = (start + disk_visited) % candidates.len();
            disk_visited += 1;
            let candidate = &mut candidates[index];
            if worktree_preservation_waits_for_owner(&health, &candidate.task_id) { continue; }
            if store.is_task_paused(&candidate.task_id).unwrap_or(true) { continue; }
            visited_tasks.insert(candidate.task_id.clone());
            let Some(task) = terminal_cache_task(&store, &candidate.task_id, |task| task_is_terminal_for_worktree_reclaim(task) && !terminal_cache_sweep_due(task, now, &config)) else {
                crate::worktree_runtime::cache_diagnostics::record(&candidate.task_id, &candidate.path, "eligibility", "task_unavailable", "disk owner absent or store lookup failed");
                continue;
            };
            let idle_due = terminal_cache_sweep_due(&task, now, &config);
            if !idle_due && !terminal_worktree_cache_purge_due_in_store(store.as_ref(), &task, now, &config) {
                crate::worktree_runtime::cache_diagnostics::record(&candidate.task_id, &candidate.path, "eligibility", "not_due", "disk owner not terminal, retained for recovery or too young");
                continue;
            }
            let Some(bound) = parse_worktree(&task) else {
                crate::worktree_runtime::cache_diagnostics::record(&candidate.task_id, &candidate.path, "ownership", "worktree_unavailable", "no current worktree record");
                continue;
            };
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&bound.repo_root);
            if finalized_git_free_husk(&store, &task, Path::new(&bound.path)) { continue; }
            if crate::worktree_runtime::cache_scan::unchanged(&task, &bound.path, idle_due) {
                crate::worktree_runtime::cache_diagnostics::record(&candidate.task_id, &candidate.path, "selection", "unchanged_since_clean_scan", "an earlier scan found no build output and nothing has changed since");
                continue;
            }
            if crate::execution_binding::verify(projects.as_ref(), store.as_ref(), &bound, true).await.is_err() {
                crate::worktree_runtime::cache_diagnostics::record(&candidate.task_id, &candidate.path, "identity", "identity_unverifiable", "execution binding verification refused");
                continue;
            }
            let Some(guard) = ops.claim(&candidate.task_id, "terminal cache purge") else {
                crate::worktree_runtime::cache_diagnostics::record(&candidate.task_id, &candidate.path, "operation", "operation_busy", "disk cache purge operation slot is occupied");
                continue;
            };
            let run_anchor = task.started_at.unwrap_or(task.time_created);
            let (attempt, witnessed) = pass.purge(guard, Arc::clone(&store), candidate.task_id.clone(), run_anchor, Some(candidate.clone()), now, config.clone(), TerminalCachePurgeMode::IdleSweep);
            if let Some(witnessed) = witnessed {
                bytes_reclaimed = bytes_reclaimed.saturating_add(attempt.bytes);
                *candidate = witnessed;
            }
        }
        *disk_cursor_slot.lock().expect("disk cache cursor poisoned") =
            if candidates.is_empty() { 0 } else { (start + disk_visited) % candidates.len() };
        let Ok(task_paths) = rows else { return (bytes_reclaimed, candidates) };
        let mut rows_visited = 0;
        while rows_visited < task_paths.len() && !pass.exhausted() {
            let (task_id, recorded_path) = &task_paths[rows_visited];
            rows_visited += 1;
            let folder = recorded_path.as_deref().and_then($crate::worktree_runtime::janitor::project_io::enter);
            if worktree_preservation_waits_for_owner(&health, task_id) || visited_tasks.contains(task_id) || crate::worktree_runtime::cache_diagnostics::recorded_checkout_absent(task_id, recorded_path.as_deref()) { continue; }
            drop(folder);
            let task_id = task_id.clone();
            if store.is_task_paused(&task_id).unwrap_or(true) { continue; }
            visited_tasks.insert(task_id.clone());
            let Some(task) = terminal_cache_task(&store, &task_id, |task| task_is_terminal_for_worktree_reclaim(task) && !terminal_cache_sweep_due(task, now, &config)) else { continue };
            let Some(bound) = parse_worktree(&task) else { continue };
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&bound.repo_root);
            if finalized_git_free_husk(&store, &task, Path::new(&bound.path)) { continue; }
            let idle_due = terminal_cache_sweep_due(&task, now, &config);
            if !Path::new(&bound.path).is_dir() || (!idle_due && !terminal_worktree_cache_purge_due_in_store(store.as_ref(), &task, now, &config)) {
                crate::worktree_runtime::cache_diagnostics::record(&task_id, Path::new(&bound.path), "eligibility", "not_due_or_absent", "row owner has no live checkout or is not cache-eligible");
                continue;
            }
            if crate::worktree_runtime::cache_scan::unchanged(&task, &bound.path, idle_due) {
                crate::worktree_runtime::cache_diagnostics::record(&task_id, Path::new(&bound.path), "selection", "unchanged_since_clean_scan", "an earlier scan found no build output and nothing has changed since");
                continue;
            }
            if crate::execution_binding::verify(projects.as_ref(), store.as_ref(), &bound, true).await.is_err() {
                crate::worktree_runtime::cache_diagnostics::record(&task_id, Path::new(&bound.path), "identity", "identity_unverifiable", "row execution binding verification refused");
                continue;
            }
            let Some(guard) = ops.claim(&task_id, "terminal cache purge") else {
                crate::worktree_runtime::cache_diagnostics::record(&task_id, Path::new(&bound.path), "operation", "operation_busy", "row cache purge operation slot is occupied");
                continue;
            };
            let run_anchor = task.started_at.unwrap_or(task.time_created);
            let (attempt, _) = pass.purge(guard, Arc::clone(&store), task_id, run_anchor, None, now, config.clone(), TerminalCachePurgeMode::IdleSweep);
            bytes_reclaimed = bytes_reclaimed.saturating_add(attempt.bytes);
        }
        // A pass that ran out of budget resumes after the last row it reached; a full page
        // continues from its end; a short page wraps around to the first row.
        *row_cursor_slot.lock().expect("cache sweep cursor poisoned") = if rows_visited < task_paths.len() {
            if rows_visited == 0 { row_cursor } else { task_paths[rows_visited - 1].0.clone() }
        } else if task_paths.len() == TERMINAL_CACHE_SWEEP_CHUNK {
            task_paths.last().map(|(id, _)| id.clone()).unwrap_or_default()
        } else {
            String::new()
        };
        (bytes_reclaimed, candidates)
        }).await else { return 0 };
        candidates.clone_from_slice(&updated);
        bytes
    }

    $crate::worktree_reclaim_pass_methods!();


    async fn worktree_runtime_send_reclaim_notices(&self) {
        use $crate::checkouts::preserve::PRESERVATION_FAILURE_TERMINAL_RETRIES;
        // Blocking reclaim workers cannot dispatch owner wakes. Drain their notices before
        // the sweep cadence gate, so a refusal is routed on the next maintenance tick.
        let notices = std::mem::take(&mut self.health_store_snapshot.lock().expect("health snapshot poisoned").worktree_retention_notices);
        for (task_id, error) in notices {
            self.notify_parent_of_worktree_retention(&task_id, format!("worktree-untracked-retained-{task_id}"), system_reminder(&format!("Background task {task_id}: reclaim kept its worktree rather than hashing or deleting untracked scratch. {error}"))).await;
        }
        let skipped = std::mem::take(&mut self.health_store_snapshot.lock().expect("health snapshot poisoned").worktree_skipped_untracked_notices);
        for (task_id, text) in skipped {
            self.notify_parent_of_worktree_retention(&task_id, format!("worktree-skipped-untracked-retained-{task_id}"), system_reminder(&text)).await;
        }
        // Terminal preservation failures notify the owner once (the effect id
        // deduplicates across passes): the checkout is kept, retries stop, and
        // the exact remaining paths stay on the task's work show record.
        let exhausted = std::mem::take(&mut self.health_store_snapshot.lock().expect("health snapshot poisoned").worktree_exhausted_notices);
        for (task_id, error) in exhausted {
            let path = self.health_store_snapshot.lock().expect("health snapshot poisoned")
                .worktree_preservation_failures.iter()
                .find(|row| row.task_id == task_id)
                .map(|row| row.path.clone())
                .unwrap_or_else(|| "its recorded path".to_string());
            self.notify_parent_of_worktree_retention(&task_id, format!("worktree-preservation-exhausted-{task_id}"), system_reminder(&format!("Background task {task_id}: worktree preservation failed {PRESERVATION_FAILURE_TERMINAL_RETRIES} consecutive times, so core recorded preservation as exhausted and will not retry it. The worktree is kept at {path}; the exact remaining paths are in the task's work show cleanup record. Discard the task to remove the worktree. Last error: {error}"))).await;
        }
    }

    async fn worktree_runtime_retry_finalized_worktree_removals(
        &self, now: i64, timeout: i64, review_grace_ms: i64,
        registrations: Arc<Mutex<crate::worktree_reclaim::RegistrationListings>>,
    ) {
        use $crate::checkouts::log::log_changeable_worktree_reclaim_refusal;
        use $crate::checkouts::preserve::worktree_preservation_waits_for_owner;
        use $crate::checkouts::reclaim::{
            persist_identity_reclaim_refusal, settle_stable_worktree_reclaim_refusal,
            worktree_reclaim_due, worktree_retained_for_task,
        };
        use $crate::checkouts::remove::keep_finalized_mismatched_checkout;
        let _step = worktree_timing::Step::enter("worktree_finalized_retries");
        let config = self.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
        match worktree_timing::measure("worktree_reclaim_rows", || self.store.list_worktree_reclaim_candidates()) {
            Ok(candidates) => {
                let task_owners = Arc::new($crate::worktree_runtime::checkout_owners::CheckoutTaskOwners::default());
                for task in candidates.into_iter().map(WorktreeReclaimCandidate::into_task_record) {
                    if worktree_preservation_waits_for_owner(&self.health_store_snapshot, &task.background_task_id) { continue; }
                    if self.work.worker_is_paused(&task.background_task_id) { continue; }
                    if worktree_retained_for_task(self.store.as_ref(), &task, now) {
                        crate::worktree_runtime::janitor::post_closed_overflow_notice(self.store.as_ref(), &task, now);
                        continue;
                    }
                    if worktree_cleanup_completed(&task) {
                        continue;
                    }
                    let closed_older = self.store.is_closed_older_execution(&task.background_task_id).unwrap_or(false);
                    if closed_older && self.store.closed_execution_stop_confirmed(&task.background_task_id) != Ok(true) { continue; }
                    if !closed_older && task.terminal_reason.as_deref() == Some("cancelled")
                        && !worktree_cleanup_started(&task)
                    {
                        let aborts_settled =
                            self.cancel_abort_intent_ids(&task).ok().is_some_and(|ids| {
                                ids.is_empty() || self.cancel_abort_intents_allow_cleanup(&ids)
                            });
                        // A hung or unprovable abort defers destructive cleanup, but not forever:
                        // the configured inactivity window remains the outer bound for retry.
                        if !aborts_settled
                            && !worktree_reclaim_due(self.store.as_ref(), &task, now, timeout, review_grace_ms)
                        {
                            continue;
                        }
                    }
                    let Some(wt) = parse_worktree(&task) else {
                        continue;
                    };
                    let _folder = $crate::worktree_runtime::janitor::project_io::enter(&wt.repo_root);
                    // A previous attempt can remove the directory and fail to delete its branch.
                    // Resume Git cleanup in that case, not the filesystem-only cleanup path.
                    let Some(checkout_absent) = $crate::worktree_runtime::recreated_checkout::is_gone(&wt.path).await else { continue; };
                    // The tip is recorded before every required branch deletion. Without this
                    // record, keep the old absent-path behavior, including during a repo outage.
                    let attempted_branch_cleanup = worktree_cleanup_value(&task, "tipRecordedAt")
                        .and_then(|value| value.as_i64()).is_some();
                    let resume_branch_cleanup = if checkout_absent && attempted_branch_cleanup {
                        let worktree = wt.clone();
                        match tokio::task::spawn_blocking(move || crate::worktree::task_branch_tip_for_cleanup(&worktree)).await {
                            Ok(Ok(tip)) => tip.is_some(),
                            // An unreadable repository does not prove the attempted deletion succeeded.
                            Ok(Err(_)) => true,
                            Err(_) => continue,
                        }
                    } else { false };
                    if checkout_absent && !resume_branch_cleanup {
                        settle_stable_worktree_reclaim_refusal(self.store.as_ref(), &task, &wt, "path_absent", now);
                        continue;
                    }
                    if crate::worktree_runtime::reclaim_retry::cooling_down(Path::new(&wt.path), crate::worktree_runtime::reclaim_retry::Leg::Finalized, now) {
                        continue;
                    }
                    let owner_store = Arc::clone(&self.store);
                    let owner_task = task.clone();
                    let owner_worktree = wt.clone();
                    let task_owners = Arc::clone(&task_owners);
                    match tokio::task::spawn_blocking(move || {
                        keep_finalized_mismatched_checkout(owner_store.as_ref(), &owner_task, &owner_worktree, owner_task.worktree_version, &task_owners)
                    }).await {
                        Ok(Some(error)) => {
                            self.notify_parent_of_worktree_head_mismatch(&task.background_task_id, &wt, &error).await;
                            continue;
                        }
                        Ok(None) => {}
                        Err(_) => continue,
                    }
                    if !resume_branch_cleanup && !git_free_reclaim_candidate(Path::new(&wt.path), Some(&wt)) {
                        if let Err(refusal) = crate::execution_binding::verify_removal(self.projects_consumer(), Arc::clone(&self.store), &config, &task.background_task_id, &wt, crate::execution_binding::RemovalKind::Checkout).await {
                            persist_identity_reclaim_refusal(self.store.as_ref(), &task.background_task_id, &wt, task.worktree_version, &refusal, now);
                            drop(crate::worktree_runtime::reclaim_retry::Attempt::begin(
                                Path::new(&wt.path), Some(&wt), &task.background_task_id,
                                crate::worktree_runtime::reclaim_retry::task_state(Some(&task), None), None, now, crate::worktree_runtime::reclaim_retry::Leg::Finalized,
                            ));
                            continue;
                        }
                        let verdict_worktree = wt.clone();
                        let verdict_registrations = Arc::clone(&registrations);
                        // The verdict lists the repository's registrations with `git worktree
                        // list` and inspects the checkout on disk, so it runs on the blocking pool.
                        let verdict = tokio::task::spawn_blocking(move || {
                            let mut listings = verdict_registrations.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                            crate::worktree_reclaim::finalized_reclaim_path_verdict_in(&verdict_worktree, &mut listings)
                        })
                        .await
                        .unwrap_or_else(|error| crate::worktree_reclaim::FinalizedReclaimPathVerdict::Retry {
                            reason: format!("registration check worker failed: {error}"),
                        });
                        match verdict {
                            crate::worktree_reclaim::FinalizedReclaimPathVerdict::Admit => {}
                            // The path vanished after the first check. The next pass must
                            // check the branch before settling an absent checkout.
                            crate::worktree_reclaim::FinalizedReclaimPathVerdict::Settle { reason: "path_absent" } => continue,
                            crate::worktree_reclaim::FinalizedReclaimPathVerdict::Settle { reason } => {
                                // An unregistered checkout will not be repaired by the next
                                // identical sweep, so stamp it before an admission is logged.
                                // Busy bridges, leases, teardown claims, and lookup failures are
                                // changeable and deliberately continue through the retry path instead.
                                settle_stable_worktree_reclaim_refusal(
                                    self.store.as_ref(),
                                    &task,
                                    &wt,
                                    reason,
                                    now,
                                );
                                continue;
                            }
                            crate::worktree_reclaim::FinalizedReclaimPathVerdict::Retry { reason } => {
                                drop(crate::worktree_runtime::reclaim_retry::Attempt::begin(
                                    Path::new(&wt.path), Some(&wt), &task.background_task_id,
                                    crate::worktree_runtime::reclaim_retry::task_state(Some(&task), None), None, now, crate::worktree_runtime::reclaim_retry::Leg::Finalized,
                                ));
                                log_changeable_worktree_reclaim_refusal(
                                    Path::new(&wt.path),
                                    Some(&task.background_task_id),
                                    &reason,
                                );
                                continue;
                            }
                        }
                    }
                    let reason = if closed_older {
                        "discarded-retry"
                    } else if worktree_cleanup_requires_validation(&task) {
                        "finalized-retry"
                    } else {
                        "discarded-retry"
                    };
                    self.worktree_runtime_schedule_worktree_removal_at(
                        &task.background_task_id,
                        wt,
                        task.worktree_version,
                        true,
                        reason,
                        now,
                        resume_branch_cleanup,
                    );
                }
            }
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: finalized worktree cleanup retry list failed: {error}"
            ),
        }
    }

    async fn worktree_runtime_schedule_disk_worktree_removal(
        &self, prepared: DiskReclaimPrepared, queued: QueuedDiskRemoval,
        window: WorktreeReclaimWindow,
    ) {
        use $crate::checkouts::log::log_disk_truth_refusal;
        use $crate::checkouts::reclaim::persist_identity_reclaim_refusal;
        #[cfg(any(test, feature = "test-support"))]
        use $crate::checkouts::remove::record_scheduled_worktree_removal;
        use $crate::checkouts::remove::{run_bounded_worktree_removal, worktree_removal_permits};
        let WorktreeReclaimWindow { now, .. } = window;
        let config = self.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
        let DiskReclaimPrepared {
            candidate,
            identity_version,
            bound,
            admission,
            admit,
            missing_registration, finalized_husk,
            filesystem_only,
            retry_attempt,
        } = prepared;
        if !filesystem_only {
            let Some(worktree) = bound.as_ref() else {
                log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "execution_binding_missing", "Git candidate has no recorded repository provenance", now);
                return;
            };
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&worktree.repo_root);
            if let Err(refusal) = crate::execution_binding::verify_removal(self.projects_consumer(), Arc::clone(&self.store), &config, &candidate.task_id, worktree, crate::execution_binding::RemovalKind::Checkout).await {
                persist_identity_reclaim_refusal(self.store.as_ref(), &candidate.task_id, worktree, identity_version, &refusal, now);
                return;
            }
        }
        let ops = self.checkout_slots.clone();
        let task_id = candidate.task_id.clone();
        let store = Arc::clone(&self.store);
        let health_store_snapshot = Arc::clone(&self.health_store_snapshot);
        let identity_consumer = self.projects_consumer();
        let runtime = self.clone();
        let mismatch_slot = Arc::new(Mutex::new(None));
        let mismatch_try = Arc::clone(&mismatch_slot);
        let notify_task_id = candidate.task_id.clone();
        // Queued behind the process-wide removal bound; the task's op slot is claimed
        // only once a removal slot is free, and a busy slot skips to the next pass. The
        // retry record travels with the claim so that a skip records no backoff: the
        // removal never ran, and a backoff would make the next passes skip it too.
        #[cfg(any(test, feature = "test-support"))]
        let watched_task_id = candidate.task_id.clone();
        let removal = tokio::spawn(async move {
            let stopped = if admission.special == Some(crate::worktree_reclaim::SpecialReclaim::Detached) {
                let proof = async {
                    let task = store.get_task(&task_id).ok()??;
                    if task.session_id.as_deref().is_none_or(str::is_empty) { return None; }
                    let status = tokio::time::timeout(Duration::from_secs(3), runtime.work.prompt_session_status(runtime.work_context().ports, &task)).await.ok()?;
                    crate::worktree_runtime::reclaim_proof::StoppedDetached::observe(&task, status)
                }.await;
                if proof.is_none() { retry_attempt.abandon(); return; }
                proof
            } else { None };
            let _ = run_bounded_worktree_removal(
                worktree_removal_permits(),
                // The queue place travels with the claim and is released before the task's
                // operation slot, so the first pass that can claim that slot again may also
                // queue the checkout again. A busy slot releases it at once.
                move || match ops.claim(&task_id, "worktree removal") {
                    Some(guard) => Some((guard, queued, retry_attempt)),
                    None => {
                        retry_attempt.abandon();
                        None
                    }
                },
                move |(guard, queued, retry_attempt)| {
                    let _guard = guard;
                    let _queued = queued;
                    Self::worktree_runtime_reclaim_disk_worktree_held(
                        &store, &health_store_snapshot,
                        DiskReclaimPrepared {
                            candidate, identity_version, bound, admission, admit,
                             missing_registration, finalized_husk, filesystem_only, retry_attempt,
                        },
                         window, identity_consumer, config, mismatch_try, stopped,
                    );
                },
            ).await;
            let mismatch = mismatch_slot.lock().expect("head mismatch slot poisoned").take();
            if let Some((wt, error)) = mismatch {
                runtime.notify_parent_of_worktree_head_mismatch(&notify_task_id, &wt, &error)
                    .await;
            }
        });
        #[cfg(any(test, feature = "test-support"))]
        record_scheduled_worktree_removal(&watched_task_id, removal);
        #[cfg(not(any(test, feature = "test-support")))]
        drop(removal);
    }

    // Operation and queue guards remain with the caller while this worker owns the retry record.
    fn worktree_runtime_reclaim_disk_worktree_held(
        store: &Arc<AlfonsoCoreStore>, health_store_snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
        prepared: DiskReclaimPrepared, window: WorktreeReclaimWindow,
        identity_consumer: Arc<dyn ProjectsConsumer>, config: crate::worktree::WorktreesConfig,
        mismatch_try: Arc<Mutex<Option<(crate::worktree::TaskWorktree, String)>>>,
        stopped: Option<crate::worktree_runtime::reclaim_proof::StoppedDetached>,
    ) {
        use $crate::checkouts::log::log_disk_truth_refusal;
        use $crate::checkouts::pool::{disk_truth_pool_lookup, reclaim_pool_path_owners};
        use $crate::checkouts::reclaim::{
            disk_truth_task_lookup, persist_identity_reclaim_refusal, task_annotation_for_reclaim,
            task_is_terminal_for_worktree_reclaim, worktree_resume_retention_active,
        };
        use $crate::checkouts::remove::maybe_interfere_worktree_cas;
        let DiskReclaimPrepared {
            identity_version, bound, admission, admit, missing_registration, finalized_husk, filesystem_only,
            mut retry_attempt, ..
        } = prepared;
        let WorktreeReclaimWindow { now, timeout, review_grace_ms } = window;
        if !filesystem_only || missing_registration {
            let Some(worktree) = bound.as_ref() else {
                log_disk_truth_refusal(&admission.candidate, Some(&admission.candidate.task_id), "preservation", "missing registration has no recorded repository or branch; directory retained", now);
                return;
            };
            use crate::execution_binding::RemovalKind;
            let kind = if missing_registration { RemovalKind::MissingRegistration } else { RemovalKind::Checkout };
            if let Err(refusal) = crate::execution_binding::verify_removal_sync(identity_consumer, Arc::clone(store), &config, &admission.candidate.task_id, worktree, kind) {
                persist_identity_reclaim_refusal(store.as_ref(), &admission.candidate.task_id, worktree, identity_version, &refusal, now);
                return;
            }
        }
        let original = admission.candidate.clone();
        let mut candidate = match crate::disk_truth::revalidate_candidate(&original) {
            Ok(candidate) => candidate,
            Err(error) => {
                log_disk_truth_refusal(
                    &original,
                    Some(&original.task_id),
                    "final_revalidation",
                    &error,
                    now,
                );
                return;
            }
        };
        let task_lookup = disk_truth_task_lookup(store.as_ref(), &candidate, now, review_grace_ms);
        if let crate::worktree_reclaim::TaskLookup::LookupFailed(error) = &task_lookup {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "task_lookup",
                error,
                now,
            );
            return;
        }
        let pool_lookup = disk_truth_pool_lookup(store.as_ref(), &candidate);
        let admission = match admit(
            candidate.clone(),
            task_lookup,
            pool_lookup,
            now,
            timeout,
            review_grace_ms,
        ) {
            Ok(admission) => admission,
            Err(refusal) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "final_admission",
                    &format!("candidate changed before reclaim: {refusal:?}"),
                    now,
                );
                return;
            }
        };
        candidate = admission.candidate;
        if crate::worktree_runtime::activity::skip_if_in_use(&candidate.path, now) {
            return;
        }
        match crate::worktree::probe_worktree_bridge_alive(
            &candidate.path.to_string_lossy(),
        ) {
            Ok(false) => {}
            Ok(true) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    "task bridge still has live handles",
                    now,
                );
                return;
            }
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    &error,
                    now,
                );
                return;
            }
        }
        let teardown_guard = match crate::worktree::begin_worktree_teardown(
            &candidate.path.to_string_lossy(),
        ) {
            Ok(Some(guard)) => guard,
            Ok(None) => return,
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "teardown_claim",
                    &error,
                    now,
                );
                return;
            }
        };
        // The teardown marker fences new bridge attaches. Repeat containment, identity,
        // age, task, pool, and liveness checks while the marker is held.
        candidate = match crate::disk_truth::revalidate_candidate(&candidate) {
            Ok(candidate) => candidate,
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "final_revalidation",
                    &error,
                    now,
                );
                drop(teardown_guard);
                return;
            }
        };
        let task_lookup = disk_truth_task_lookup(store.as_ref(), &candidate, now, review_grace_ms);
        let pool_lookup = disk_truth_pool_lookup(store.as_ref(), &candidate);
        let admission = match admit(
            candidate,
            task_lookup,
            pool_lookup,
            now,
            timeout,
            review_grace_ms,
        ) {
            Ok(admission) => admission,
            Err(refusal) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: disk-truth final admission refused: {refusal:?}");
                drop(teardown_guard);
                return;
            }
        };
        let admission_message =
            crate::worktree_reclaim::disk_truth_admission_text(&admission);
        let candidate = admission.candidate.clone();
        match crate::worktree::probe_worktree_bridge_alive(
            &candidate.path.to_string_lossy(),
        ) {
            Ok(false) => {}
            Ok(true) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    "task bridge became live during reclaim race",
                    now,
                );
                drop(teardown_guard);
                return;
            }
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    &error,
                    now,
                );
                drop(teardown_guard);
                return;
            }
        }

        if filesystem_only && !(if missing_registration { crate::worktree_reclaim::has_missing_worktree_registration(&candidate) } else { git_free_reclaim_candidate(&candidate.path, admission.task.as_ref().filter(|_| !finalized_husk).and_then(|task| task.worktree.as_ref())) }) {
            log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "identity_changed", "filesystem-only candidate gained Git metadata or an execution binding", now);
            drop(teardown_guard);
            return;
        }
        let overflow = admission.special == Some(crate::worktree_reclaim::SpecialReclaim::CleanOverflow);
        let task_for_cleanup = if admission.task.is_some() {
            match store.get_task(&candidate.task_id) {
                Ok(Some(task))
                    if (task_is_terminal_for_worktree_reclaim(&task) || stopped.is_some_and(|proof| proof.still_current(&task)))
                        && (if finalized_husk { finalized_cleanup_complete(store, &task) } else { missing_registration || task.finalized_at.is_none() || overflow })
                        && (if overflow { crate::worktree_runtime::reclaim_proof::overflow_retained(&task) } else { !worktree_manual_recovery_required(&task) })
                        && !(uncarried_files_retain_checkout(store.as_ref(), &task) || unsettled_delivery_retains_checkout(store.as_ref(), &task))
                        && !worktree_resume_retention_active(store.as_ref(), &task, now, review_grace_ms) =>
                {
                    let mut annotation = task_annotation_for_reclaim(&task);
                    let Ok(recycled_pool_pointer) = crate::worktree_reclaim::validate_disk_reclaim_pointer(
                        &candidate, annotation.worktree.as_ref(), || finalized_husk,
                    ) else { return; };
                    if recycled_pool_pointer { annotation.worktree = None; }
                    // The row is stamped reclaimed only after the directory is gone.
                    // Every check between here and the removal can still keep the
                    // directory, and a row stamped reclaimed while its directory exists
                    // drops out of the unfinalized-task and known-path listings.
                    let overflow_row = overflow.then_some(task.row_version);
                    if overflow_row.is_some() && filesystem_only { return; }
                    Some((annotation, task.worktree_version, overflow_row, recycled_pool_pointer))
                }
                Ok(Some(_)) | Ok(None) | Err(_) => {
                    drop(teardown_guard);
                    return;
                }
            }
        } else {
            None
        };
        let (task_for_cleanup, claimed_version, overflow_row, recycled_pool_pointer) = match task_for_cleanup {
            Some((annotation, version, overflow_row, recycled)) => (Some(annotation), Some(version), overflow_row, recycled),
            None => (None, None, None, false),
        };
        // Confirm the checkout version and delivery hold again just before deletion.
        let pool_owners = Mutex::new(Vec::new());
        let row_unchanged = || -> bool {
            let Some(expected_version) = claimed_version else { return true; };
            match reclaim_pool_path_owners(store.as_ref(), &candidate, now, review_grace_ms) {
                Ok(Some(owners)) => *pool_owners.lock().unwrap() = owners,
                Ok(None) => {
                    if !matches!(store.worktree_path_has_other_owner(
                        &candidate.task_id, &candidate.path.to_string_lossy(),
                    ), Ok(false)) { return false; }
                }
                Err(_) => return false,
            }
            maybe_interfere_worktree_cas(store.as_ref(), &candidate.task_id);
            let detail = match store.get_task(&candidate.task_id) {
                Ok(Some(current)) if current.worktree_version == expected_version
                    && (!finalized_husk || finalized_git_free_husk(store, &current, &candidate.path))
                    && (!recycled_pool_pointer || crate::worktree_reclaim::points_to_recycled_pool_slot(&candidate, parse_worktree(&current).as_ref()))
                    && stopped.is_none_or(|proof| proof.still_current(&current))
                    && overflow_row.is_none_or(|version| version == current.row_version)
                    && !unsettled_delivery_retains_checkout(store.as_ref(), &current) => return true,
                Ok(Some(current)) => format!("task row changed before reclaim (version {})", current.worktree_version),
                Ok(None) => "task row disappeared before reclaim".to_string(),
                Err(error) => error.to_string(),
            };
            log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "task_cas", &detail, now);
            false
        };
        if !matches!(
            disk_truth_pool_lookup(store.as_ref(), &candidate),
            crate::worktree_reclaim::PoolLookup::NotPool
        ) {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "pool_lookup",
                "pool ownership changed before cleanup",
                now,
            );
            drop(teardown_guard);
            return;
        }
        match crate::worktree::probe_worktree_bridge_alive(
            &candidate.path.to_string_lossy(),
        ) {
            Ok(false) => {}
            Ok(true) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    "task bridge became live before cleanup",
                    now,
                );
                drop(teardown_guard);
                return;
            }
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    &error,
                    now,
                );
                drop(teardown_guard);
                return;
            }
        }
        if let Err(error) = crate::disk_truth::revalidate_candidate(&candidate) {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "pre_cleanup_revalidation",
                &error,
                now,
            );
            drop(teardown_guard);
            return;
        }
        Self::worktree_runtime_apply_disk_worktree_reclaim(
            store, health_store_snapshot,
            DiskReclaimCleanup {
                candidate: &candidate, task_for_cleanup: &task_for_cleanup,
                // Removing the planned directory does not reclaim the slot named in the row.
                claimed_version: claimed_version.filter(|_| !recycled_pool_pointer),
                bound: &bound, filesystem_only, missing_registration, finalized_husk, window,
                pool_owners: &pool_owners, overflow_clean_only: overflow_row.is_some(),
            },
            teardown_guard, &mut retry_attempt, row_unchanged, admission_message, mismatch_try,
        );
    }

    // All final read/admission fences passed. Keep the marker through preservation and row writes.
    fn worktree_runtime_apply_disk_worktree_reclaim(
        store: &Arc<AlfonsoCoreStore>, health_store_snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
        cleanup: DiskReclaimCleanup<'_>,
        teardown_guard: crate::worktree::WorktreeTeardownGuard,
        retry_attempt: &mut crate::worktree_runtime::reclaim_retry::Attempt,
        row_unchanged: impl Fn() -> bool, admission_message: String,
        mismatch_try: Arc<Mutex<Option<(crate::worktree::TaskWorktree, String)>>>,
    ) {
        use $crate::checkouts::log::{
            log_disk_truth_refusal, log_kept_worktree_head_mismatch, log_removed_checkout_files,
            log_worktree_reclaim_admission, reclaim_stop_log_throttle,
        };
        use $crate::checkouts::preserve::{
            clear_worktree_preservation_failure, commit_reclaim_worktree_changes,
            ensure_terminal_preservation_row, note_worktree_preservation_failure,
            note_worktree_preservation_owner_wait, preservation_exhausted_marker,
            preserve_declared_artifacts_before_reclaim, record_preservation_exhausted,
            terminal_preservation_row, PRESERVATION_FAILURE_TERMINAL_RETRIES,
        };
        #[cfg(any(test, feature = "test-support"))]
        use $crate::checkouts::ready::{
            RECLAIM_BRANCH_READY_ERROR_IDENTITY_BREAK, RECLAIM_BRANCH_READY_IDENTITY_REFUSALS,
        };
        use $crate::checkouts::reclaim::worktree_for_disk_candidate;
        let DiskReclaimCleanup {
            candidate, task_for_cleanup, bound, claimed_version, filesystem_only,
            missing_registration, finalized_husk, window, pool_owners, overflow_clean_only,
        } = cleanup;
        let now = window.now;
        log_worktree_reclaim_admission(admission_message);
        if retry_attempt.defer_if_git_unavailable(filesystem_only) { return; }
        // Either the durable exhaustion marker or the terminal row stops preservation retries.
        // An explicit discard can still remove the checkout and clear the marker.
        let exhausted_marker = store
            .get_task(&candidate.task_id)
            .ok()
            .flatten()
            .and_then(|task| preservation_exhausted_marker(&task));
        let exhausted_row =
            terminal_preservation_row(&health_store_snapshot, &candidate.task_id);
        if exhausted_marker.is_some() || exhausted_row.is_some() {
            if exhausted_marker.is_none() {
                if let Some(row) = exhausted_row.as_ref() {
                    record_preservation_exhausted(
                        store.as_ref(),
                        &candidate.task_id,
                        &row.last_error,
                        now,
                    );
                }
            }
            if exhausted_row.is_none() {
                if let Some(marker) = exhausted_marker.as_ref() {
                    ensure_terminal_preservation_row(
                        &health_store_snapshot,
                        &candidate,
                        marker,
                        now,
                    );
                }
            }
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "preservation",
                &format!(
                    "preservation recorded exhausted after {} consecutive failures; worktree retained without retry; discard the task to remove it",
                    PRESERVATION_FAILURE_TERMINAL_RETRIES
                ),
                now,
            );
            drop(teardown_guard);
            return;
        }
        let (worktree, attempted_branch, repo_root) = if filesystem_only {
            // Do not run Git to rediscover that a plain directory is not a checkout,
            // and never search its parent directory for a repository to borrow.
            if !(if missing_registration { crate::worktree_reclaim::has_missing_worktree_registration(&candidate) } else { git_free_reclaim_candidate(&candidate.path, task_for_cleanup.as_ref().filter(|_| !finalized_husk).and_then(|task| task.worktree.as_ref())) }) {
                drop(teardown_guard);
                return;
            }
            let branch = task_for_cleanup.as_ref().and_then(|task| task.worktree.as_ref()).map(|worktree| worktree.branch.clone()).filter(|branch| !branch.is_empty());
            (None, branch, None)
        } else {
            worktree_for_disk_candidate(&candidate, task_for_cleanup.as_ref())
        };
        let mut preservation_failure = None;
        if let Some(worktree) = worktree.as_ref() {
            preserve_declared_artifacts_before_reclaim(store.as_ref(), &candidate.task_id, worktree);
        }
        let result = if overflow_clean_only {
            let Some(worktree) = worktree else { return; };
            crate::worktree::clean_reclaim::remove_after_teardown(&worktree, row_unchanged)
        } else if let Some(worktree) = worktree {
            let kept = crate::worktree::KeptCheckout::observe(&worktree);
            let git = crate::worktree::task_git_scope(&worktree, &candidate.task_id);
            match git.as_ref().map_err(|message| crate::worktree::WorktreeStateRefusal {
                code: "worktree_uninspectable", message: message.clone(),
            }).and_then(|_| crate::worktree::require_worktree_branch_ready(
                &worktree,
                "preserve and reclaim the inactive worktree",
            )) {
                Ok(()) => match if work_item_releases_untracked(store.as_ref(), &candidate.task_id) {
                    let paths = crate::worktree::authored_reclaim_leftovers(&worktree.path, &worktree.repo_root)
                        .map(|entries| entries.into_iter().map(|entry| entry.path).collect::<Vec<_>>()).unwrap_or_default();
                    log_removed_checkout_files(&candidate.task_id, &paths);
                    crate::worktree::commit_released_worktree_changes(&worktree.path, &candidate.task_id, &worktree.base_sha)
                } else { commit_reclaim_worktree_changes(&worktree.path, &candidate.task_id, &worktree.base_sha) } {
                    crate::worktree::WipCommitOutcome::Clean => {
                        if !row_unchanged() {
                            drop(teardown_guard);
                            return;
                        }
                        crate::worktree::remove_kept_worktree_after_teardown(&kept, false)
                    }
                    crate::worktree::WipCommitOutcome::Committed(_) => {
                        if let Err(error) =
                            crate::disk_truth::revalidate_candidate_identity(&candidate)
                        {
                            log_disk_truth_refusal(
                                &candidate,
                                Some(&candidate.task_id),
                                "pre_cleanup_identity",
                                &error,
                                now,
                            );
                            drop(teardown_guard);
                            return;
                        }
                        if !row_unchanged() {
                            drop(teardown_guard);
                            return;
                        }
                        crate::worktree::remove_kept_worktree_after_teardown(&kept, false)
                    }
                    crate::worktree::WipCommitOutcome::SkippedUntracked(paths) => {
                        if let Err(error) = crate::disk_truth::revalidate_candidate_identity(candidate) {
                            log_disk_truth_refusal(candidate, Some(&candidate.task_id), "pre_cleanup_identity", &error, now);
                            drop(teardown_guard);
                            return;
                        }
                        let detail = note_worktree_preservation_owner_wait(&health_store_snapshot, candidate, paths);
                        retry_attempt.defer_to_preservation_retry();
                        log_disk_truth_refusal(candidate, Some(&candidate.task_id), "preservation", &detail, now);
                        drop(teardown_guard);
                        return;
                    }
                    crate::worktree::WipCommitOutcome::Failed(error) => {
                        let preservation_error =
                            format!("WIP preservation failed: {error}");
                        if let Err(identity_error) =
                            crate::disk_truth::revalidate_candidate_identity(&candidate)
                        {
                            log_disk_truth_refusal(
                                &candidate,
                                Some(&candidate.task_id),
                                "pre_cleanup_identity",
                                &identity_error,
                                now,
                            );
                            drop(teardown_guard);
                            return;
                        }
                        if crate::worktree::is_untracked_preservation_refusal(&error) {
                            // This is expected retention of owner-controlled scratch, not
                            // a broken core service. Do not add it to degraded-health rows.
                            clear_worktree_preservation_failure(&health_store_snapshot, &candidate.task_id);
                            health_store_snapshot.lock().expect("health snapshot poisoned").worktree_retention_notices.insert(candidate.task_id.clone(), error.clone());
                        } else {
                            let newly_terminal = note_worktree_preservation_failure(
                                &health_store_snapshot,
                                &candidate,
                                preservation_error.clone(),
                                None,
                                now,
                            );
                            if newly_terminal {
                                record_preservation_exhausted(
                                    store.as_ref(),
                                    &candidate.task_id,
                                    &preservation_error,
                                    now,
                                );
                                health_store_snapshot.lock().expect("health snapshot poisoned").worktree_exhausted_notices.insert(candidate.task_id.clone(), preservation_error.clone());
                            }
                            retry_attempt.defer_to_preservation_retry();
                        }
                        log_disk_truth_refusal(
                            &candidate,
                            Some(&candidate.task_id),
                            "preservation",
                            &format!(
                                "reclaim refused after preservation failure; attempted branch={} error={preservation_error}",
                                attempted_branch.as_deref().unwrap_or("<absent>")
                            ),
                            now,
                        );
                        drop(teardown_guard);
                        return;
                    }
                },
                Err(error) => {
                    #[cfg(any(test, feature = "test-support"))]
                    {
                        let break_identity = {
                            let mut target = RECLAIM_BRANCH_READY_ERROR_IDENTITY_BREAK
                                .lock()
                                .expect("branch-ready identity hook poisoned");
                            if target.as_deref() == Some(candidate.task_id.as_str()) {
                                target.take();
                                true
                            } else {
                                false
                            }
                        };
                        if break_identity {
                            let moved = candidate.path.with_extension("identity-break");
                            std::fs::rename(&candidate.path, &moved)
                                .expect("move candidate before identity revalidation");
                            std::fs::create_dir(&candidate.path)
                                .expect("replace candidate before identity revalidation");
                        }
                    }
                    if let Err(identity_error) =
                        crate::disk_truth::revalidate_candidate_identity(&candidate)
                    {
                        #[cfg(any(test, feature = "test-support"))]
                        RECLAIM_BRANCH_READY_IDENTITY_REFUSALS
                            .lock()
                            .expect("branch-ready identity refusals poisoned")
                            .push(candidate.task_id.clone());
                        log_disk_truth_refusal(
                            &candidate,
                            Some(&candidate.task_id),
                            "pre_cleanup_identity",
                            &identity_error,
                            now,
                        );
                        drop(teardown_guard);
                        return;
                    }
                    let preservation_error = error.to_string();
                    let newly_terminal = note_worktree_preservation_failure(
                        &health_store_snapshot,
                        &candidate,
                        preservation_error.clone(),
                        Some(error.code),
                        now,
                    );
                    if newly_terminal {
                        record_preservation_exhausted(
                            store.as_ref(),
                            &candidate.task_id,
                            &preservation_error,
                            now,
                        );
                        health_store_snapshot.lock().expect("health snapshot poisoned").worktree_exhausted_notices.insert(candidate.task_id.clone(), preservation_error.clone());
                    }
                    retry_attempt.defer_to_preservation_retry();
                    if error.code == "worktree_head_mismatch" {
                        *mismatch_try.lock().expect("head mismatch slot poisoned") =
                            Some((worktree.clone(), preservation_error.clone()));
                    }
                    if error.code == "worktree_head_mismatch"
                        && store.get_task(&candidate.task_id).ok().flatten().is_some_and(|task| task.finalized_at.is_some())
                    {
                        log_kept_worktree_head_mismatch(&worktree.path, &preservation_error);
                    } else {
                        log_disk_truth_refusal(
                            &candidate,
                            Some(&candidate.task_id),
                            "preservation",
                            &format!(
                                "reclaim refused after preservation failure; attempted branch={} error={preservation_error}",
                                attempted_branch.as_deref().unwrap_or("<absent>")
                            ),
                            now,
                        );
                    }
                    drop(teardown_guard);
                    return;
                }
            }
        } else {
            if missing_registration {
                let preservation = (|| {
                    let worktree = bound.as_ref().ok_or("missing recorded worktree")?;
                    let task = store.get_task(&candidate.task_id).map_err(|error| error.to_string())?
                        .ok_or("missing task row for preservation")?;
                    let value: Value = serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
                        .map_err(|error| error.to_string())?;
                    if work_item_releases_untracked(store.as_ref(), &candidate.task_id) {
                        crate::worktree::unregistered_checkout_files(
                            &candidate, worktree, value["tipSha"].as_str(), &leftovers_output_dir(Some(&task), worktree),
                            crate::worktree::UnregisteredCheckoutAction::Discard,
                        ).map(|paths| log_removed_checkout_files(&candidate.task_id, &paths))
                    } else { crate::worktree::preserve_unregistered_checkout(
                        &candidate, worktree, value["tipSha"].as_str(),
                        &leftovers_output_dir(Some(&task), worktree),
                    ) }
                })();
                if let Err(error) = preservation {
                    log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "preservation", &format!("unregistered checkout retained: {error}"), now);
                    health_store_snapshot.lock().expect("health snapshot poisoned").worktree_retention_notices.insert(candidate.task_id.clone(), error);
                    drop(teardown_guard);
                    return;
                }
            } else if !finalized_husk {
                preservation_failure = Some(
                    "branch or repository identity was unavailable; no branch was guessed".to_string(),
                );
            }
            if !row_unchanged() {
                drop(teardown_guard);
                return;
            }
            if missing_registration {
                crate::worktree::remove_unregistered_task_directory_after_teardown(
                    &candidate,
                    attempted_branch.as_deref(),
                )
            } else {
                crate::worktree::remove_directory_after_teardown(
                    &candidate.path.to_string_lossy(),
                    repo_root.as_deref(),
                    attempted_branch.as_deref(),
                )
            }
        };
        if let Some(error) = preservation_failure.as_deref() {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "preservation",
                &format!(
                    "reclaim proceeded after preservation failure; attempted branch={} error={error}",
                    attempted_branch.as_deref().unwrap_or("<absent>")
                ),
                now,
            );
        }
        if preservation_failure.is_none() || result.removed {
            clear_worktree_preservation_failure(&health_store_snapshot, &candidate.task_id);
        }
        if result.removed {
            // The directory is gone, so the row may now say so. A row written during
            // the removal keeps its newer state unstamped; readiness checks the path
            // itself and re-creates a missing checkout from its branch on revival.
            if let Some(expected_version) = claimed_version {
                let owners = pool_owners.lock().unwrap();
                let stamped = if owners.is_empty() {
                    store.mark_worktree_reclaimed(&candidate.task_id, expected_version, now)
                } else {
                    store.mark_worktree_owners_reclaimed(&owners, now)
                };
                match stamped {
                    Ok(WorktreeCasOutcome::Applied { .. }) => {}
                    Ok(WorktreeCasOutcome::Lost { current }) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: reclaimed worktree {} but task {} changed during removal (version {current}); not stamped reclaimed",
                        candidate.path.display(), candidate.task_id
                    ),
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: reclaimed worktree {} but could not stamp task {} reclaimed: {error}",
                        candidate.path.display(), candidate.task_id
                    ),
                }
            }
            let mut throttle = reclaim_stop_log_throttle().lock().expect("reclaim stop log poisoned");
            throttle.clear(&candidate.path.to_string_lossy());
            if let Some(worktree) = bound.as_ref() { throttle.clear(&worktree.path); }
        }
        if !result.removed {
            let error = result.error.as_deref().unwrap_or("directory cleanup failed");
            if !crate::worktree::is_operator_lock_refusal(error) {
                log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "cleanup", error, now);
            }
        }
        drop(teardown_guard);
    }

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
    async fn worktree_runtime_ensure_worktree_ready(&self, task: &ManagerTaskRecord, mode: $crate::worktree_runtime::WorktreeReadinessMode) -> bool {
        self.worktree_runtime_ensure_worktree_ready_detail(task, mode).await.is_none()
    }

/// Like `ensure_worktree_ready` but returns the blocking reason on failure (None = ready).
    /// A worktree-version loss is retried once from a fresh durable read; a second loss leaves the
    /// prompt path with the typed `worktree_not_ready` retryable result instead of clobbering a newer
    /// worktree owner.
    async fn worktree_runtime_ensure_worktree_ready_detail(&self, task: &ManagerTaskRecord, mode: $crate::worktree_runtime::WorktreeReadinessMode) -> Option<String> {
        let Some(guard) = self.checkout_slots.claim(&task.background_task_id, "worktree readiness/hydration") else {
            return Some(self.checkout_slots.busy_reason(&task.background_task_id));
        };
        self.worktree_runtime_ensure_worktree_ready_detail_held(task, &guard, mode).await
    }

    /// Readiness under a guard the caller already holds. A follow-up revival
    /// must keep the task's worktree-op exclusion from readiness through the
    /// terminal-to-running claim: the terminal cache purge takes the same guard,
    /// and when readiness released it before the claim, a purge could win its
    /// store CAS in the gap and delete `target/` under a worker that had just
    /// gone running. The guard reference proves the caller holds it for the whole span.
    async fn worktree_runtime_ensure_worktree_ready_detail_held(
        &self,
        task: &ManagerTaskRecord,
        _guard: &WorktreeOpGuard,
        mode: $crate::worktree_runtime::WorktreeReadinessMode,
    ) -> Option<String> {
        use $crate::checkouts::ready::repair_stale_revival_dependencies;
        use $crate::checkouts::remove::maybe_interfere_worktree_cas;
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
            if let Err(error) = self.work.revalidate_task_root_for_readiness(&current, mode).await {
                return Some(error.message);
            }
            let (record_store, mut worktree_version) = (Arc::clone(&self.store), current.worktree_version);
            let hydration_prompt = current.initial_prompt_json.clone();
            let hydration_addendum = current.prompt.clone();
            let task_state = current.task_state.clone().unwrap_or_else(|| current.status_snapshot.clone());
            let run_anchor = current.started_at.unwrap_or(current.time_created);
            let cfg = $crate::worktree_runtime::service_items::settings_for_repository(&self.core_ctx.worktrees.lock().expect("worktrees poisoned"), &wt.repo_root, &self.core_ctx.project_root);
            let tells_worker = matches!(mode, $crate::worktree_runtime::WorktreeReadinessMode::ExistingWorker);
            let mut enrichment = match &self.hydration_enrichment {
                Some(hook) => match hook.begin(self.store.as_ref(), &task_id) {
                    Ok(run) => run,
                    Err(error) => return Some(error),
                },
                None => None,
            };
            let task_id_for_blocking = task_id.clone();
            // Hydration may replace a partial cache directory; artifacts the task declared inside
            // it are preserved first, exactly as the build-output drop does.
            let declared_artifacts = crate::artifact_preservation::declared_artifacts_for_task(self.store.as_ref(), &task_id);
            if let Some(run) = enrichment.as_mut() {
                if let Err(error) = run.gather(&self.store, &self.core_ctx.projects_consumer).await {
                    return Some(error);
                }
            }
            let updated = tokio::task::spawn_blocking(move || {
                // Re-creation, hydration and the build budget each make sure the
                // container's sibling links exist; one memo lets them share one scan.
                let launch = crate::worktree::LaunchMemo::new();
                let _launch = launch.enter();
                // Re-materialize a reclaimed directory from its surviving branch.
                let recreated = $crate::worktree_runtime::recreated_checkout::make_if_gone(record_store.as_ref(), &mut wt, &cfg, &current, &mut worktree_version)
                    .map_err(|e| $crate::worktree_runtime::checkout_removed_detail(&task_id_for_blocking, e))?;
                let cfg = cfg.for_preparation(&wt);
                // Initial launch already tried dependency hydration and reported any
                // failure in the first prompt. Do not retry it or defer that prompt.
                // Revivals still protect dependency trees a worker may be using.
                if !(task_state == "starting" && crate::worktree::node_hydration_failure(&wt).is_some()) {
                    let task_id = task_id_for_blocking.clone();
                    let worktree_path = wt.path.clone();
                    let preserve = move |rel: &str, path: &std::path::Path| {
                        let outcome = crate::artifact_preservation::preserve_declared_artifacts(
                            &crate::artifact_preservation::preserved_artifacts_root(),
                            &task_id,
                            std::path::Path::new(&worktree_path),
                            &[(rel.to_string(), path.to_path_buf())],
                            &declared_artifacts,
                            now_ms(),
                        );
                        crate::artifact_preservation::log_outcome(&task_id, &outcome);
                        if outcome.retain.is_empty() {
                            Ok(())
                        } else {
                            Err(format!("declared artifacts could not be preserved: {}", outcome.notices.join("; ")))
                        }
                    };
                    let pending = wt.hydration_pending || crate::worktree::has_missing_purged_cargo_output(&wt, run_anchor);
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
                        crate::worktree::hydrate_task_dependencies(&mut wt, &cfg, Some(&preserve), crate::worktree::ExistingDependencies::Keep).err()
                    };
                    let failure = match failure {
                        Some(error) if crate::worktree::is_node_replacement_refusal(&error) => {
                            let failure = repair_stale_revival_dependencies(&task_id_for_blocking, &task_state, &mut wt, &cfg, &preserve, error).err();
                            if failure.is_none() && pending { crate::worktree::mark_node_packages_present(&mut wt); }
                            failure
                        }
                        failure => failure,
                    };
                    if let Some(error) = failure {
                        if (!tells_worker && !crate::worktree::node_install_is_off(&error)) || crate::worktree::is_node_replacement_refusal(&error) {
                            return Err(error);
                        }
                        crate::worktree::record_node_hydration_failure(&mut wt, &error);
                    }
                }
                let frozen_inputs = enrichment.as_ref().map(|run| run.frozen_inputs()).unwrap_or_default();
                crate::worktree::hydrate_task_context_with_frozen_inputs(
                    &mut wt,
                    hydration_prompt.as_deref(),
                    hydration_addendum.as_deref(),
                    &frozen_inputs,
                )?;
                if let Some(run) = enrichment {
                    run.write(std::path::Path::new(&wt.path))?;
                }
                if let Some(files) = recreated { files.note_missing(&mut wt); }
                crate::worktree::ensure_hydration_excludes(&wt.path)?;
                crate::worktree::ensure_worktree_build_budget(&wt, &cfg)?;
                Ok::<_, String>((wt, worktree_version))
            })
            .await;

            let (wt, expected_worktree_version) = match updated {
                Ok(Ok(made)) => made,
                Ok(Err(msg)) => {
                    if !msg.starts_with("internal_doc_input_refused:") || self.claim_hydration_refusal_log(&task_id) {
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

    $crate::worktree_task_log_claim_methods!();

/// The hung-guard escalation clock starts when the acquire CLAIMED the slot (the
    /// claim CAS stamps last_verified_at), never when the slot was first created: an
    /// hours-old ready slot is claimed with a fresh clock. Anchoring on created_at
    /// judged live sub-second-old acquires as hung and rip their claims mid-git-
    /// conversion when an hours-old ready slot has just been claimed.
    fn pool_escalation_anchor(row: &WorktreePoolRecord) -> i64 {
        row.last_verified_at.unwrap_or(row.created_at)
    }

async fn worktree_runtime_recover_worktree_pool_rows(self: &Arc<Self>, now: i64) {
        use $crate::checkouts::pool::{
            pool_recovery_can_forward_adopt, pool_slot_checkout_is_current, pool_slot_matches_task,
            PoolAcquireIntent, PoolRecoveryClassification, POOL_GUARD_ESCALATION_MS,
        };
        let _step = worktree_timing::Step::enter("worktree_pool_recovery");
        let rows = worktree_timing::measure("worktree_pool_rows", || self
            .store
            .list_worktree_pool_slots(None)
            .unwrap_or_default());
        let mut roots = None;
        for row in rows {
            if !matches!(
                row.state,
                WorktreePoolState::Acquiring | WorktreePoolState::QuarantinedPendingGuard
            ) {
                continue;
            }
            let claim_live = self.checkout_slots.pool_claim_live(row.pool_id);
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
            if roots.is_none() { roots = self.pool_roots().await; }
            let Some(roots) = &roots else { return; };
            // A launch may have moved the slot while recovery waited for the registry.
            if !pool_slot_checkout_is_current(&row) || !self.store.get_worktree_pool_slot(row.pool_id)
                .is_ok_and(|current| current.is_some_and(|current| current.row_version == row.row_version)) { continue; }
            if claim_live && row.state == WorktreePoolState::Acquiring {
                // Drop the live-launch marker before publishing the pending-guard state. The delayed
                // launch can only lose its next database update; it cannot become a second filesystem
                // owner while its task and slot locks are still held.
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] pool slot {} acquire exceeded the guard escalation window; revoking the live claim",
                    row.pool_id
                );
                self.checkout_slots.revoke_pool_claim(row.pool_id);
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
            let Some(_task_guard) = self.checkout_slots.claim(&intent.task_id, "pool acquisition recovery") else {
                continue;
            };
            let Some(slot_guard) = self.checkout_slots.claim_pool_slot(row.pool_id) else {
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
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&repo_root);
            let classification = tokio::task::spawn_blocking(move || {
                let _slot_guard = slot_guard;
                let pool_sha = crate::worktree::branch_head_sha(&repo_root, &pool_branch);
                let target_sha = crate::worktree::branch_head_sha(&repo_root, &target_branch);
                let pool_clean = crate::worktree::pool_git_scope(&repo_root, &path, &expected_base_sha).ok().and_then(|_git| crate::worktree::read_worktree_dirty_status(&path))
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
                        self.requeue_pool_task(&intent.task_id).await;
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
                        self.requeue_pool_task(&intent.task_id).await;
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

async fn requeue_pool_task(&self, task_id: &str) {
        if matches!(
            self.work.transition_task(self.work_context().ports, task_id, TaskTransitionEvent::CreateNotSentRollback, |_u| {})
                .await,
            Ok(TransitionResult::Applied)
        ) {
            if let Ok(Some(task)) = self.store.get_task(task_id) {
                self.work.queued.lock().expect("queued poisoned").insert(
                    task_id.to_string(),
                    QueuedTask::from_record(&task, now_ms()),
                );
            }
        }
    }

    fn pool_project_repo_root(&self) -> Option<String> {
        self.pool_maintenance.project_repo_root
            .get_or_init(|| {
                let _folder = $crate::worktree_runtime::janitor::project_io::enter(&self.core_ctx.project_root);
                crate::worktree::repository_root(&self.core_ctx.project_root.to_string_lossy()).ok()
            })
            .clone()
    }

    fn mark_pool_audit_due(&self, repo_root: &str) {
        self.pool_audit_state
            .lock()
            .expect("pool audit state poisoned")
            .entry(repo_root.to_string())
            .or_default()
            .audit_due = true;
    }

    fn claim_due_pool_audits(&self, repos: HashSet<String>, now: i64) -> Vec<String> {
        use $crate::checkouts::pool::WORKTREE_POOL_AUDIT_INTERVAL_MS;
        let mut repos = repos.into_iter().collect::<Vec<_>>();
        repos.sort();
        let mut state = self
            .pool_audit_state
            .lock()
            .expect("pool audit state poisoned");
        repos
            .into_iter()
            .filter(|repo_root| {
                let repo = state.entry(repo_root.clone()).or_default();
                let periodic_due = repo.last_audit_at.is_none_or(|last| {
                    now.saturating_sub(last) >= WORKTREE_POOL_AUDIT_INTERVAL_MS
                });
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
        let mut state = self
            .pool_audit_state
            .lock()
            .expect("pool audit state poisoned");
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
        self.pool_audit_state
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
        self.audit_pool_repository_with_authority(owner, cfg, manager_paths, now).await
    }

    async fn audit_pool_repository_with_authority(
        &self, owner: &PoolRoot, cfg: crate::worktree::WorktreesConfig,
        manager_paths: Arc<HashSet<String>>, now: i64,
    ) -> Option<usize> {
        use $crate::checkouts::pool::pool_slot_checkout_is_current;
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
        if repo_slots.iter().any(|row| !pool_slot_checkout_is_current(row)) {
            return None;
        }
        let live = repo_slots
            .iter()
            .map(|row| row.branch.clone())
            .collect::<HashSet<_>>();
        // Prefixes from legacy rows or custom configuration can overlap. Every
        // root's durable pool paths are a deletion fence, not just this root's.
        let live_paths = self.store.list_worktree_pool_slots(None).ok()?
            .iter()
            .map(|row| row.path.clone())
            .collect::<HashSet<_>>();
        let prefix = repo_slots
            .first()
            .and_then(|slot| Path::new(&slot.path).parent().map(Path::to_path_buf))
            .or_else(|| crate::worktree::pool_path_prefix(&cfg, &repo_root).ok())?;
        let (repo_for_audit, binding) = (repo_root.clone(), owner.binding.clone());
        let outcome = tokio::task::spawn_blocking(move || {
            $crate::worktree_runtime::pool_audit::audit_artifacts(
                &repo_for_audit, binding.as_ref(), &prefix, &live, &live_paths, &manager_paths,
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
        repos: HashSet<String>,
        cfg: &crate::worktree::WorktreesConfig,
        manager_paths: Arc<HashSet<String>>,
        now: i64,
    ) {
        use $crate::checkouts::pool::POOL_AUDIT_CONCURRENCY;
        let due = self.claim_due_pool_audits(repos, now);
        if due.is_empty() { return; }
        // Revalidate once after row maintenance. An unavailable or conflicting
        // census, or an unapproved or missing root, leaves its audit due.
        let authority = self.pool_roots().await;
        let mut audits = tokio::task::JoinSet::new();
        for repo_root in due {
            let Some(owner) = authority.as_ref().and_then(|roots| roots.get(&repo_root)).filter(|owner| owner.eligible).cloned() else {
                self.finish_pool_audit(&repo_root, now, None);
                continue;
            };
            while audits.len() >= POOL_AUDIT_CONCURRENCY {
                if let Some(Err(error)) = audits.join_next().await {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] worktree pool audit task failed: {error}");
                }
            }
            let runtime = Arc::clone(self);
            let config = cfg.clone();
            let paths = Arc::clone(&manager_paths);
            let folder = $crate::worktree_runtime::janitor::project_io::enter(&owner.root);
            audits.spawn(worktree_timing::off_runtime(async move {
                let _folder = folder;
                let result = runtime
                    .audit_pool_repository_with_authority(&owner, config, paths, now)
                    .await;
                runtime.finish_pool_audit(&repo_root, now, result);
            }));
        }
        while let Some(result) = audits.join_next().await {
            if let Err(error) = result {
                eprintln!("[{PREFRONTAL_MODULE_ID}] worktree pool audit task failed: {error}");
            }
        }
    }

    async fn worktree_runtime_maintain_worktree_pool(
        self: &Arc<Self>,
        now: i64,
    ) -> WorktreePoolTickTelemetry {
        self.maintain_worktree_pool_with_path_reader(now, || self.store.list_worktree_task_paths())
            .await
    }

async fn worktree_runtime_maintain_worktree_pool_with_path_reader<F>(self: &Arc<Self>, now: i64, read_paths: F) -> WorktreePoolTickTelemetry
    where
        F: FnOnce() -> ManagerStoreResult<Vec<String>>,
    {
        use $crate::checkouts::pool::{
            excess_ready_pool_slots, pool_slot_checkout_is_current,
            WORKTREE_POOL_FILL_ZOMBIE_AGE_MS,
        };
        let mut telemetry = WorktreePoolTickTelemetry::default();
        let cfg = self.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
        let Some(roots) = self.pool_roots().await else { return telemetry; };
        let mut rows = match worktree_timing::measure("worktree_pool_rows", || self.store.list_worktree_pool_slots(None)) {
            Ok(rows) => rows,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] worktree pool enumeration failed: {error}");
                return telemetry;
            }
        };
        // A replacement checkout must never reclaim the previous incarnation's
        // paths or labels, even when it occupies the same filesystem path.
        worktree_timing::measure("worktree_pool_identity", || rows.retain(pool_slot_checkout_is_current));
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
            let Some(_slot_guard) = self.checkout_slots.claim_pool_slot(row.pool_id) else {
                continue;
            };
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&row.path);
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
        repos.extend(roots.values().filter(|root| root.eligible).map(|root| root.root.clone()));
        if let Some(repo_root) = self.pool_project_repo_root() {
            repos.insert(repo_root);
        }
        repos.extend(
            self.pool_audit_state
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
        let recent_launches = match worktree_timing::measure("worktree_recent_launches", || self.pool_maintenance.recent_launches(&self.store, now)) {
            Ok(recent) => recent,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] pool recent-launch read failed: {error}; keeping ready slots and deferring refill"
                );
                None
            }
        };
        let warm_order = recent_launches
            .as_deref()
            .map(|recent| crate::worktree_runtime::pool_ranking::warm_repository_order(recent, self.pool_project_repo_root()));
        let excess_ready = warm_order.as_deref().map_or_else(HashSet::new, |order| {
            excess_ready_pool_slots(&rows, order, cfg.pool.size, |row| {
                roots.get(&row.repo_root).is_some_and(|root| root.eligible && root.matches_slot(row))
            })
        });

        // An authoritative removal, revocation, or owner change drains unadopted
        // slots. In-flight acquisitions remain under recovery's task/slot guards.
        let drain_step = worktree_timing::Step::enter("worktree_pool_drain");
        for row in &rows {
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&row.repo_root);
            let missing_repo_root = crate::worktree::pool_repo_root_is_missing(&row.repo_root);
            let retired = missing_repo_root
                || !roots.get(&row.repo_root).is_some_and(|root| root.eligible && root.matches_slot(row));
            let should_drain = match row.state {
                WorktreePoolState::Ready => {
                    let digest_changed = match crate::worktree::hydration_config_digest(
                        &cfg,
                        &row.repo_root,
                    ) {
                        Ok(digest) => row.hydration_config_digest.as_deref() != Some(digest.as_str()),
                        Err(error) => {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] pool hydration config read failed for {}: {error}; holding the slot",
                                row.repo_root
                            );
                            false
                        }
                    };
                    retired || !cfg.pool.enabled
                        || cfg.pool.size <= 0
                        || excess_ready.contains(&row.pool_id)
                        || row.last_verified_at.is_some_and(|verified| {
                            now.saturating_sub(verified) > cfg.pool.slot_max_age_ms
                        })
                        || digest_changed
                }
                WorktreePoolState::Reserved | WorktreePoolState::Filling => {
                    retired || !cfg.pool.enabled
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
            let Some(_task_guard) =
                self.checkout_slots.claim(&format!("pool:repo:{}", row.repo_root), "pool repository maintenance")
            else {
                continue;
            };
            let Some(slot_guard) = self.checkout_slots.claim_pool_slot(row.pool_id) else {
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
                    crate::worktree::remove_missing_repo_pool_slot(&config, &repo_root, &path, &branch)
                        .is_ok()
                } else {
                    crate::worktree::remove_pool_worktree(&store, &repo_root, &path, &branch, now)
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
            let Some(slot_guard) = self.checkout_slots.claim_pool_slot(row.pool_id) else {
                continue;
            };
            let repo_root = row.repo_root.clone();
            let branch = row.branch.clone();
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&repo_root);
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
        let host_is_loaded = self.host_load_1m() > cfg.pool.load_threshold_1m;
        if !host_is_loaded {
            repos.retain(|repo| roots.get(repo).is_some_and(|root| root.eligible));
            worktree_timing::measure_async("worktree_pool_audits", self.run_due_pool_audits(repos, &cfg, Arc::clone(&manager_paths), now))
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
        let current_rows = match worktree_timing::measure("worktree_pool_rows", || self.store.list_worktree_pool_slots(None)) {
            Ok(rows) => rows.into_iter().filter(pool_slot_checkout_is_current).collect::<Vec<_>>(),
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
                    && roots.get(&row.repo_root).is_some_and(|root| root.matches_slot(row))
            })
            .count();
        if ready >= cfg.pool.size as usize || occupied >= cfg.pool.size as usize + 2 {
            return telemetry;
        }
        let live_starting_repos = match worktree_timing::measure_async("worktree_starting_tasks", crate::worktree_runtime::pool_refill::starting_repositories(Arc::clone(&self.store))).await {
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
            .filter(|repo| roots.get(repo).is_some_and(|root| root.eligible) && !live_starting_repos.contains(repo))
            .collect::<Vec<_>>();
        // Reading a repository's HEAD runs Git, so the search runs on the blocking pool.
        let head = tokio::task::spawn_blocking($crate::worktree_runtime::janitor::project_io::wrap_blocking(move || {
            eligible_repos.into_iter().find_map(|repo| {
                let _folder = $crate::worktree_runtime::janitor::project_io::enter(&repo);
                // A repository whose checkout is missing is skipped, rather than reserving a slot
                // that fails to fill and is drained again on every maintenance pass.
                crate::worktree::repository_head_sha(&repo)
                    .ok()
                    .map(|base_sha| (repo, base_sha))
            })
        }))
        .await;
        let Ok(Some((repo_root, base_sha))) = head else {
            return telemetry;
        };
        let Ok(fill_permit) = Arc::clone(&self.pool_fill_lane).try_acquire_owned() else {
            return telemetry;
        };
        let _folder = $crate::worktree_runtime::janitor::project_io::enter(&repo_root);
        let Ok(prefix) = crate::worktree::pool_path_prefix(&cfg, &repo_root) else { return telemetry; };
        let token = format!("fill-{}-{now}", std::process::id());
        let owner = &roots[&repo_root];
        if self.serve_core_config_project(Some(std::path::Path::new(&repo_root)), Some(&owner.project_id)).await.is_err() { return telemetry; }
        let binding_json = owner.binding.as_ref().and_then(|binding| serde_json::to_string(binding).ok());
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
        let runtime = Arc::clone(self);
        let config = $crate::worktree_runtime::service_items::settings_for_repository(&cfg, &repo_root, &self.core_ctx.project_root);
        let repo_for_fill = repo_root.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let _fill_permit = fill_permit;
            let Some(_slot_guard) = runtime.checkout_slots.claim_pool_slot(slot.pool_id) else {
                return;
            };
            let Ok(Some(current)) = runtime.store.get_worktree_pool_slot(slot.pool_id) else {
                return;
            };
            if current.state != WorktreePoolState::Reserved
                || current.fill_attempt_token != slot.fill_attempt_token
            {
                return;
            }
            let Ok(WorktreePoolCasOutcome::Applied { row_version }) =
                runtime.store.transition_worktree_pool(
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
                crate::worktree::worktree_include::copy_before_dependencies(&worktree.repo_root, &worktree.path);
                crate::worktree::hydrate_task_worktree(&mut worktree, &config);
                crate::worktree::prepare::run(&worktree, &config)
                    .map_err(crate::worktree::WorktreeError::Io)?;
                if crate::worktree::hydration_has_failures(&worktree)
                    || worktree.recorded_dirty_status(&slot.branch)
                        .as_deref()
                        .is_none_or(|status| !status.is_empty())
                {
                    return Err(crate::worktree::WorktreeError::Io(
                        "pool hydration or clean-status verification failed".to_string(),
                    ));
                }
                let latest = runtime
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
                match runtime.store.publish_worktree_pool_ready(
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
                let _ = crate::worktree::discard_pool_worktree(&repo_for_fill, &slot.path, &slot.branch);
                let _ = runtime.store.transition_worktree_pool(
                    slot.pool_id,
                    row_version,
                    WorktreePoolState::Filling,
                    WorktreePoolState::Stale,
                    now,
                );
                runtime.mark_pool_audit_due(&repo_for_fill);
            }
        });
        telemetry
    }
    };
}
pub use crate::worktree_runtime_methods;
