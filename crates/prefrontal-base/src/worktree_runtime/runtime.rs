//! Runtime declarations physically owned by the WORKTREE behavior family.
//!
//! These macros expand only at the composition-root boundary, preserving the
//! declarations' private-name resolution without returning worktree state.

#[path = "reclaim_admission_log.rs"]
mod reclaim_admission_log;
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
/// Claim the per-task worktree-op slot; returns None (skip, retry next pass) when the other
    /// path holds it. RAII: dropping the guard releases the slot.
    #[cfg(any(test, feature = "test-support"))]
    pub fn try_claim_worktree_op(&self, task_id: &str) -> Option<WorktreeOpGuard> {
        claim_worktree_op_slot(&self.worktree_ops_in_flight, task_id)
    }

    pub async fn wait_for_worktree_op(
        &self,
        task_id: &str,
        deadline: Instant,
    ) -> Result<WorktreeOpGuard, String> {
        crate::worktree_runtime::service_items::wait_for_worktree_slot(
            deadline,
            || claim_named_worktree_op_slot(&self.worktree_ops_in_flight, task_id, "prompt revival"),
            || self.worktree_op_busy_reason(task_id),
        ).await.inspect_err(|reason| eprintln!("[{PREFRONTAL_MODULE_ID}] prompt worktree wait expired: {reason}"))
    }

    /// Is a worktree operation for this task running right now in this process?
    ///
    /// Preparing a fresh worktree is the heavy part of a launch (the copy-on-write
    /// seed of `target/`, `node_modules/`, and friends; a large tree can take
    /// minutes), and it holds the per-task slot for its whole duration. A caller
    /// that deferred because the slot was taken has learned that work is IN
    /// PROGRESS, which is not the same as learning that its work cannot be done.
    pub fn worktree_op_in_flight(&self, task_id: &str) -> bool {
        self.worktree_ops_in_flight
            .lock()
            .expect("worktree ops poisoned")
            .contains_key(task_id)
    }

    /// Record that preparing this task's worktree for its first prompt began. The first
    /// call wins: later passes that defer behind the same preparation keep its start.
    pub fn note_worktree_preparation_started(&self, task_id: &str, now: i64) {
        self.worktree_preparations
            .lock()
            .expect("worktree preparations poisoned")
            .entry(task_id.to_string())
            .or_insert(WorktreePreparation {
                started_at: now,
                ready_at: None,
            });
    }

    /// Record that the worktree became ready. Only the first readiness counts: it is the
    /// moment from which a failure to deliver the first prompt is the prompt's fault.
    pub fn note_worktree_preparation_ready(&self, task_id: &str, now: i64) {
        let mut preparations = self
            .worktree_preparations
            .lock()
            .expect("worktree preparations poisoned");
        let entry = preparations
            .entry(task_id.to_string())
            .or_insert(WorktreePreparation {
                started_at: now,
                ready_at: None,
            });
        entry.ready_at.get_or_insert(now);
    }

    pub fn worktree_preparation(&self, task_id: &str) -> Option<WorktreePreparation> {
        self.worktree_preparations
            .lock()
            .expect("worktree preparations poisoned")
            .get(task_id)
            .copied()
    }

    /// Drop the record once the first prompt is settled either way, so the map only
    /// holds tasks that are still waiting to be prompted.
    fn forget_worktree_preparation(&self, task_id: &str) {
        self.worktree_preparations
            .lock()
            .expect("worktree preparations poisoned")
            .remove(task_id);
    }

    pub fn try_claim_pool_slot_op(&self, pool_id: i64) -> Option<PoolSlotOpGuard> {
        let mut set = self
            .pool_slot_guards
            .lock()
            .expect("pool slot guards poisoned");
        if !set.insert(pool_id) {
            return None;
        }
        Some(PoolSlotOpGuard {
            set: Arc::clone(&self.pool_slot_guards),
            pool_id,
        })
    }

pub fn try_claim_pool_acquire(&self, pool_id: i64) -> Option<PoolAcquireClaim> {
        let mut claims = self
            .pool_acquire_claims
            .lock()
            .expect("pool acquire claims poisoned");
        if !claims.insert(pool_id) {
            return None;
        }
        Some(PoolAcquireClaim {
            claims: Arc::clone(&self.pool_acquire_claims),
            pool_id,
        })
    }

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
        let Some(claim) = self.try_claim_pool_acquire(slot.pool_id) else {
            return Ok((None, Some(task_guard)));
        };
        let Some(slot_guard) = self.try_claim_pool_slot_op(slot.pool_id) else {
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
        if !self
            .pool_acquire_claims
            .lock()
            .expect("pool acquire claims poisoned")
            .contains(&slot.pool_id)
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
                        crate::worktree::remove_pool_worktree(&repo_root, &path, &branch).is_ok()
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
        let Some(task_guard) = claim_named_worktree_op_slot(&self.worktree_ops_in_flight, task_id, "initial worktree preparation") else {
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
            preparation_guard = claim_named_worktree_op_slot(&self.worktree_ops_in_flight, task_id, "initial prerequisite preparation");
        }
        let preparation_guard = preparation_guard.ok_or_else(|| WorktreeMaterializeError::Retry(
            ManagerOpError::store("worktree operation won the preparation guard; retry launch")))?;
        self.core_ctx.core_config.ensure_root(std::path::Path::new(&worktree.repo_root)).await
            .map_err(|refusal| WorktreeMaterializeError::Retry(ManagerOpError::invalid(refusal.message())))?;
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
            let node_failure = if worktree.hydration_pending {
                crate::worktree::hydrate_task_worktree(&mut worktree, &cfg);
                crate::worktree::node_hydration_failure(&worktree).map(str::to_string)
            } else {
                let failure = crate::worktree::hydrate_task_dependencies(&mut worktree, &cfg, None, crate::worktree::ExistingDependencies::MayReplace).err();
                if let Some(error) = &failure {
                    crate::worktree::record_node_hydration_failure(&mut worktree, error);
                }
                failure
            };
            let worktree_include = crate::worktree::worktree_include::hydrate(&worktree.repo_root, &worktree.path);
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
            // A failed hydration must not be retried by preparation or followed
            // by builds that need the missing dependencies. The worker can install
            // them later if its task actually needs Node.
            let preparation = match node_failure {
                Some(error) => crate::worktree::prepare::LaunchPreparation {
                    fact: crate::worktree::node_hydration_failure_notice(&worktree, &error),
                    build_failure: None,
                },
                None => crate::worktree::prepare::run_for_launch(&worktree, &cfg)?,
            };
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
            let Some(guard) = claim_named_worktree_op_slot(
                &self.worktree_ops_in_flight, &failure.task_id, "preservation revalidation",
            ) else {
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
        // The blocking cleanup worker cannot send the parent wake for a kept worktree through
        // the runtime's dispatch path, so it records the kept-worktree details in `kept_slot`
        // and this async task sends the wake after the worker returns.
        let ScheduledWorktreeRemoval {
            task_id, wt, intent_version, cleanup_run, delete_branch, validate_integration, reason, resume_branch_cleanup,
        } = run;
        let ops = Arc::clone(&self.worktree_ops_in_flight);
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
                    || claim_named_worktree_op_slot(&ops, &task_id, "worktree removal"),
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
        let ops = Arc::clone(&self.worktree_ops_in_flight);
        let store = Arc::clone(&self.store);
        let worktrees = Arc::clone(&self.core_ctx.worktrees);
        let task_id = task_id.to_string();
        Some(self.terminal_cache_state.start_or_join(&task_id, run_anchor, retry_until_idle(
            delay_ms as u64, initial_retry_delay_ms, WORKTREE_BUSY_RETRY_WINDOW_MS, {
            let task_id = task_id.clone();
            move || {
                // Honor policy changes made while this timer was waiting.
                let config = worktrees.lock().expect("worktrees poisoned").clone();
                let (store, ops, task_id, task_path) = (Arc::clone(&store), Arc::clone(&ops), task_id.clone(), task_path.clone());
                async move {
                    run_terminal_cache_pass(config.clone(), move |mut pass| async move {
                        let Some(guard) = claim_named_worktree_op_slot(&ops, &task_id, "terminal cache purge") else {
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
                || claim_named_worktree_op_slot(&self.worktree_ops_in_flight, &consult_id, "evidence reclaim"),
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
        let _step = worktree_timing::Step::enter("worktree_terminal_caches");
        // As for evidence: skip this pass's purge while a removal holds the cleanup slot,
        // rather than holding the whole reclaim pass behind it.
        if cleanup_slot_busy() {
            return 0;
        }
        let config = self.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
        let store = Arc::clone(&self.store);
        let ops = Arc::clone(&self.worktree_ops_in_flight);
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
            let Some(guard) = claim_named_worktree_op_slot(&ops, &candidate.task_id, "terminal cache purge") else {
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
            let Some(guard) = claim_named_worktree_op_slot(&ops, &task_id, "terminal cache purge") else {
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
                    let checkout_absent = matches!(Path::new(&wt.path).try_exists(), Ok(false));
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
        let ops = Arc::clone(&self.worktree_ops_in_flight);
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
                move || match claim_named_worktree_op_slot(&ops, &task_id, "worktree removal") {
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
        let Some(guard) = claim_named_worktree_op_slot(&self.worktree_ops_in_flight, &task.background_task_id, "worktree readiness/hydration") else {
            return Some(self.worktree_op_busy_reason(&task.background_task_id));
        };
        self.worktree_runtime_ensure_worktree_ready_detail_held(task, &guard, mode).await
    }

    pub fn worktree_op_busy_reason(&self, task_id: &str) -> String {
        let ops = self.worktree_ops_in_flight.lock().expect("worktree ops poisoned");
        match ops.get(task_id) {
            Some(op) => format!(
                "worktree operation '{}' is in progress for {task_id} (age {} ms); {}; retry after it finishes",
                op.name, op.started.elapsed().as_millis(),
                op.preservation.as_ref().map_or_else(|| "worker releases the slot on return or unwind".to_string(), |control| control.busy_detail())
            ),
            None => "worktree operation just finished; retry prompt now".to_string(),
        }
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
            let expected_worktree_version = current.worktree_version;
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
                let mut recreated = None;
                if crate::worktree::task_checkout_is_missing(&wt.path) {
                    let (made, files) = $crate::worktree_runtime::recreated_checkout::make(&wt, &cfg, &current).map_err(|e| $crate::worktree_runtime::checkout_removed_detail(&task_id_for_blocking, e))?;
                    (wt, recreated) = (made, Some(files));
                }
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
                Ok::<_, String>(wt)
            })
            .await;

            let wt = match updated {
                Ok(Ok(wt)) => wt,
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
            let claim_live = self
                .pool_acquire_claims
                .lock()
                .expect("pool acquire claims poisoned")
                .contains(&row.pool_id);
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
                self.pool_acquire_claims
                    .lock()
                    .expect("pool acquire claims poisoned")
                    .remove(&row.pool_id);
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
            let Some(_task_guard) = claim_named_worktree_op_slot(&self.worktree_ops_in_flight, &intent.task_id, "pool acquisition recovery") else {
                continue;
            };
            let Some(slot_guard) = self.try_claim_pool_slot_op(row.pool_id) else {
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
            let Some(_slot_guard) = self.try_claim_pool_slot_op(row.pool_id) else {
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
                claim_named_worktree_op_slot(&self.worktree_ops_in_flight, &format!("pool:repo:{}", row.repo_root), "pool repository maintenance")
            else {
                continue;
            };
            let Some(slot_guard) = self.try_claim_pool_slot_op(row.pool_id) else {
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
            let removed = tokio::task::spawn_blocking(move || {
                let _slot_guard = slot_guard;
                if missing_repo_root {
                    crate::worktree::remove_missing_repo_pool_slot(
                        &config,
                        &repo_root,
                        &path,
                        &branch,
                    )
                    .is_ok()
                } else {
                    crate::worktree::remove_pool_worktree(&repo_root, &path, &branch).is_ok()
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
            let Some(slot_guard) = self.try_claim_pool_slot_op(row.pool_id) else {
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
            let Some(_slot_guard) = runtime.try_claim_pool_slot_op(slot.pool_id) else {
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
            // Checkout, hydration and prepare each make sure the container's
            // sibling links exist; one memo lets them share one scan.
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

#[macro_export]
macro_rules! worktree_runtime_items {
    () => {
$crate::worktree_removal_test_seam_items!();
$crate::worktree_reclaim_test_seam_items!();
pub use $crate::worktree_runtime::service_items::FinalizeVerdict;
#[cfg(any(test, feature = "test-support"))]
pub use $crate::worktree_runtime::service_items::PLAN_WORKTREE_THREAD_RECORDER;
pub use $crate::worktree_runtime::service_items::{WorktreeMaterialization, WorktreeMaterializeError};
pub use $crate::worktree_runtime::service_items::WorktreeOpGuard;
pub use $crate::worktree_runtime::service_items::{WorktreeOpInfo, WorktreePreparation};
use $crate::worktree_runtime::service_items::append_removed_checkout_files;
pub use $crate::worktree_runtime::service_items::claim_named_worktree_op_slot;
#[cfg(any(test, feature = "test-support"))]
pub use $crate::worktree_runtime::service_items::finalize_validate_worktree;
pub use $crate::worktree_runtime::service_items::{reclaim_validate_worktree, ReclaimVerdict};
use $crate::worktree_runtime::service_items::reclaim_validate_worktree_with_leftovers;
use $crate::worktree_runtime::service_items::leftovers_output_dir;
pub use $crate::worktree_runtime::service_items::plan_task_worktree_on_blocking_pool;
use $crate::worktree_runtime::service_items::settlement_uncarried_deletion_notes;
 use $crate::worktree_runtime::service_items::uncarried_files_reclaim_hold;
  use $crate::worktree_runtime::service_items::unsettled_delivery_retains_checkout;
pub use $crate::worktree_runtime::service_items::uncarried_files_retain_checkout;
 use $crate::worktree_runtime::service_items::work_item_releases_untracked;
 use $crate::worktree_runtime::service_items::{abort_intent_allows_cancel_cleanup, worktree_cleanup_json, worktree_cleanup_requires_validation, worktree_manual_recovery_required, worktree_recovery_blocks_removal};
 pub use $crate::worktree_runtime::service_items::worktree_cleanup_started;
pub use $crate::worktree_runtime::service_items::worktree_cleanup_completed;
use $crate::worktree_runtime::service_items::{finalized_cleanup_complete, finalized_git_free_husk};
pub use $crate::worktree_runtime::service_items::worktree_cleanup_value;

struct ScheduledWorktreeRemoval {
    task_id: String,
    wt: crate::worktree::TaskWorktree,
    intent_version: i64,
    cleanup_run: ManagerTaskRecord,
    delete_branch: bool,
    validate_integration: bool,
    reason: &'static str,
    resume_branch_cleanup: bool,
}

#[derive(Clone, Copy)]
struct WorktreeReclaimWindow {
    now: i64,
    timeout: i64,
    review_grace_ms: i64,
}

struct DiskReclaimCleanup<'a> {
    candidate: &'a crate::disk_truth::DiskTruthCandidate,
    task_for_cleanup: &'a Option<crate::worktree_reclaim::TaskAnnotation>,
    bound: &'a Option<crate::worktree::TaskWorktree>,
    claimed_version: Option<i64>,
    filesystem_only: bool,
    missing_registration: bool,
    finalized_husk: bool,
    window: WorktreeReclaimWindow,
    pool_owners: &'a Mutex<Vec<ManagerTaskRecord>>,
    overflow_clean_only: bool,
}

/// The pool owner is a project/root pair, with the same checkout lifetime that
/// launch admission uses. Legacy single-root projects retain unbound slots.
#[derive(Debug, Clone)]
pub struct PoolRoot {
    pub project_id: String,
    root: String,
    pub binding: Option<crate::projects_consumer::ExecutionBinding>,
    pub eligible: bool,
}

impl PoolRoot {
    fn matches_slot(&self, slot: &WorktreePoolRecord) -> bool {
        let binding = slot.execution_binding_json.as_deref()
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
        && planned.project_id_hint.as_ref().is_none_or(|id| id == &owner.project_id)
        && planned.execution_binding == owner.binding
}

fn pool_slot_checkout_is_current(slot: &WorktreePoolRecord) -> bool {
    let Some(json) = slot.execution_binding_json.as_deref() else { return true; };
    let Ok(binding) = serde_json::from_str::<crate::projects_consumer::ExecutionBinding>(json) else {
        return false;
    };
    let _folder = $crate::worktree_runtime::janitor::project_io::enter(&slot.repo_root);
    binding.root == slot.repo_root
        && slot.project_id.as_deref() == Some(binding.project_id.as_str())
        && crate::task_lifecycle::launch_admission::read_checkout_identity(&slot.repo_root)
            .is_ok_and(|(common, incarnation)| common == binding.common_dir && incarnation == binding.incarnation)
}

/// A fill flight may be slow, but an absent directory after a day proves the persisted filling row
/// is a zombie rather than an active materialization. Existing paths remain with normal fill recovery.
pub const WORKTREE_POOL_FILL_ZOMBIE_AGE_MS: i64 = 24 * 60 * 60 * 1_000;

/// Stable repositories receive an orphan-label backstop without paying for a Git child every tick.
pub const WORKTREE_POOL_AUDIT_INTERVAL_MS: i64 = 10 * 60_000;
/// Bound the Git/filesystem pressure when a fleet-wide boot or backstop audit becomes due.
const POOL_AUDIT_CONCURRENCY: usize = 4;

#[derive(Debug, Clone, Copy)]
pub struct PoolAuditState {
    audit_due: bool,
    audit_in_flight: bool,
    last_audit_at: Option<i64>,
    remaining_orphan_directories: usize,
}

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

/// How often the worktree inactivity-reclaim pass runs (it stats every candidate directory).
pub const WORKTREE_RECLAIM_INTERVAL_MS: i64 = crate::worktree_runtime::reclaim_retry::RECLAIM_PASS_MS;

// Markers are a seven-day signal. Hourly cleanup bounds stale retention without
// restatting the historical backlog on every ten-minute admission pass.
pub const WORKTREE_MARKER_PRUNE_INTERVAL_MS: i64 = 60 * 60 * 1_000;
pub const WORKTREE_MARKER_PRUNE_CHUNK: usize = 2_000;

/// How long a scheduled worktree removal, or a completion-time cache purge, keeps polling
/// while another operation holds the task's worktree slot before giving up. It is shorter
/// than `WORKTREE_RECLAIM_INTERVAL_MS`, so a retry loop started by one reclaim pass has
/// ended before the next pass schedules the same cleanup again; the later pass is the retry.
/// A cache purge that a running build defers restarts this window after each deferral.
pub const WORKTREE_BUSY_RETRY_WINDOW_MS: i64 = WORKTREE_RECLAIM_INTERVAL_MS / 2;

/// Serialize checkout, evidence and terminal-cache cleanup across the process. Each can unlink
/// hundreds of thousands of build files; separate limits still let a completion backlog flood
/// the disk. Acquire the shared slot asynchronously before occupying a blocking thread.
pub const WORKTREE_REMOVAL_CONCURRENCY: usize = 1;

/// Whether every cleanup slot is taken right now. The reclaim pass checks this before its
/// own inline cleanup so it skips that work instead of waiting; a removal that takes the
/// slot just after the check only delays the pass, as before.
fn cleanup_slot_busy() -> bool {
    worktree_removal_permits().available_permits() == 0
}

/// The process-wide removal slots behind `WORKTREE_REMOVAL_CONCURRENCY`.
pub fn worktree_removal_permits() -> Arc<tokio::sync::Semaphore> {
    static PERMITS: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    Arc::clone(PERMITS.get_or_init(|| {
        Arc::new(tokio::sync::Semaphore::new(WORKTREE_REMOVAL_CONCURRENCY))
    }))
}



/// Run one worktree removal on the blocking pool once one of `permits` is free, holding it
/// until the removal returns. `claim` runs after the permit is granted and may decline
/// (the task is busy), which releases the permit and returns None. Otherwise returns the
/// removal's result, or its join error.
pub async fn run_bounded_worktree_removal<G, T>(
    permits: Arc<tokio::sync::Semaphore>,
    claim: impl FnOnce() -> Option<G>,
    removal: impl FnOnce(G) -> T + Send + 'static,
) -> Option<Result<T, tokio::task::JoinError>>
where
    G: Send + 'static,
    T: Send + 'static,
{
    let permit = permits.acquire_owned().await.ok()?;
    let claimed = claim()?;
    Some(
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            removal(claimed)
        })
        .await,
    )
}

// Read again under the operation guard: cache disposal may have updated only the worktree version.
fn read_scheduled_worktree_removal(
    store_try: &AlfonsoCoreStore, task_id_try: &str, wt_try: &crate::worktree::TaskWorktree,
    cleanup_run: &ManagerTaskRecord,
) -> Option<(ManagerTaskRecord, crate::worktree::TaskWorktree)> {
    // Cache disposal can acquire the task's operation guard before
    // removal, changing its stored version without starting a new run.
    // Read the latest version under that same guard only while the
    // worker run, lifecycle row and checkout identity still match.
    let fresh = store_try.get_task(&task_id_try).ok().flatten()?;
    if worktree_retained_for_task(store_try, &fresh, now_ms()) { return None; }
    if store_try.is_closed_older_execution(task_id_try).ok()? && store_try.closed_execution_stop_confirmed(task_id_try) != Ok(true) { return None; }
    let current_worktree = parse_worktree(&fresh)?;
    if !scheduled_worktree_removal_matches(&fresh, cleanup_run, &current_worktree, wt_try, work_item_releases_untracked(store_try, task_id_try)) {
        return None;
    }

    Some((fresh, current_worktree))
}

fn scheduled_worktree_removal_matches(
    fresh: &ManagerTaskRecord, cleanup_run: &ManagerTaskRecord,
    current_worktree: &crate::worktree::TaskWorktree, expected: &crate::worktree::TaskWorktree,
    release_untracked: bool,
) -> bool {
    (release_untracked || crate::internal_docs::reclaim_hold(fresh.worktree_json.as_deref()).is_none())
        && fresh.started_at == cleanup_run.started_at && fresh.row_version == cleanup_run.row_version
        && fresh.finalized_at == cleanup_run.finalized_at && task_is_terminal_for_worktree_reclaim(fresh)
        && current_worktree.path == expected.path && current_worktree.branch == expected.branch
        && current_worktree.base_sha == expected.base_sha && current_worktree.repo_root == expected.repo_root
}

// Preservation may write patches, commits, and refusal rows, but never releases the caller's guards.
#[allow(clippy::too_many_arguments)]
fn preserve_scheduled_worktree_removal(
    store_try: &AlfonsoCoreStore, run: &ScheduledWorktreeRemoval, filesystem_only: bool, clean_mismatch: bool,
    retry_refusal: &Option<Arc<Mutex<String>>>, mark_removal_failed: &impl Fn(),
    kept_try: &Mutex<Option<KeptLeftovers>>, refused_try: &Mutex<Option<String>>,
) -> Option<(i64, Option<String>)> {
    let ScheduledWorktreeRemoval {
        task_id: task_id_try, wt: wt_try, intent_version, cleanup_run: fresh,
        delete_branch, validate_integration, reason, resume_branch_cleanup,
    } = run;
    let intent_version = *intent_version;
    let validate_integration = *validate_integration;
    let delete_branch = *delete_branch;
    let mut cleanup_version = intent_version;
    let mut kept_tip = None;
    let _git = if filesystem_only || !Path::new(&wt_try.path).is_dir() { None } else {
        match crate::worktree::task_git_scope(wt_try, task_id_try) {
            Ok(scope) => Some(scope),
            Err(error) => { mark_removal_failed(); persist_worktree_cleanup_result(store_try, task_id_try, wt_try, intent_version, Some(&error), Some(&error), validate_integration, now_ms()); return None; }
        }
    };
    let mut preserved_unintegrated: Option<&'static str> = None;
    let release_untracked = work_item_releases_untracked(store_try, task_id_try);
    if store_try.is_closed_older_execution(task_id_try).ok()? || crate::worktree_runtime::reclaim_proof::overflow_retained(fresh) {
        crate::task_lifecycle::work_service::WorkService::prepare_discard_internal_docs_from_store(store_try, fresh, wt_try).commit();
    }
    let validate = !filesystem_only && !clean_mismatch && !resume_branch_cleanup && validate_integration;
    let mut released_paths = if !validate && !filesystem_only && !resume_branch_cleanup && release_untracked {
        crate::worktree::authored_reclaim_leftovers(&wt_try.path, &wt_try.repo_root)
            .map(|entries| entries.into_iter().map(|entry| entry.path).collect::<Vec<_>>()).unwrap_or_default()
    } else { Vec::new() };
    // Save a settled task's leftover edits as a patch even when Git has no commit author configured.
    if validate {
        let settled_ref =
            settled_merged_ref_for_task(store_try, &task_id_try);
        let accepted_ref = crate::worktree::accepted_delivery_ref(&task_id_try);
        match reclaim_validate_worktree_with_leftovers(
            &wt_try,
            settled_ref.as_deref(),
            Some(&accepted_ref),
            release_untracked.then_some(&mut released_paths),
        ) {
            ReclaimVerdict::DirtyLeftovers => {
                let task_row =
                    store_try.get_task(&task_id_try).ok().flatten();
                let decision = task_row
                    .as_ref()
                    .map(|task| {
                        terminal_leftover_decision(store_try, task)
                    })
                    .unwrap_or(LeftoverDecision::Keep {
                        decision: "with no settlement record",
                        settled: false,
                    });
                // A patch can't hold a staged version that differs from the file on disk, or the
                // changes inside a submodule. The checkout is then the only copy.
                let beyond_patch = matches!(decision, LeftoverDecision::Release(_))
                    && crate::worktree::patch_omits_changes(wt_try).unwrap_or(true);
                let decision = match decision {
                    LeftoverDecision::Release(decision) if beyond_patch => {
                        LeftoverDecision::Keep { decision, settled: true }
                    }
                    other => other,
                };
                match decision {
                    LeftoverDecision::Release(decision) => {
                        if !release_untracked {
                            if let Err(message) = crate::worktree::preflight_reclaim_untracked(&wt_try.path) {
                                mark_removal_failed();
                                log_reclaim_stop(&wt_try.path, &message, &format!(
                                    "[{PREFRONTAL_MODULE_ID}] ERROR: finalized worktree removal REFUSED for {}: {message}; directory and branch retained for reclaim", wt_try.path,
                                ));
                                persist_worktree_cleanup_result(
                                    store_try, &task_id_try, &wt_try, intent_version,
                                    Some(&message), Some(&message), validate_integration, now_ms(),
                                );
                                return None;
                            }
                        }
                        match save_leftovers_patch_for_task(
                            task_row.as_ref(),
                            &task_id_try,
                            &wt_try,
                        ) {
                            Ok(patch) => eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] INFO: reclaiming worktree {} of {decision} task {task_id_try}: uncommitted leftovers saved to {} before removal",
                                wt_try.path,
                                patch.display()
                            ),
                            Err(error) => {
                                mark_removal_failed();
                                let message = format!(
                                    "leftovers_patch_failed: could not save the uncommitted leftovers of this {decision} task before removal: {error}"
                                );
                                log_reclaim_stop(
                                    &wt_try.path,
                                    &message,
                                    &format!(
                                        "[{PREFRONTAL_MODULE_ID}] ERROR: finalized worktree removal REFUSED for {}: {message}; directory and branch retained for reclaim",
                                        wt_try.path
                                    ),
                                );
                                persist_worktree_cleanup_result(
                                    store_try, &task_id_try, &wt_try, intent_version,
                                    Some(&message), Some(&message), validate_integration, now_ms(),
                                );
                                return None;
                            }
                        }
                    }
                    LeftoverDecision::Keep { decision, .. } if !beyond_patch && (fresh.finalized_at.is_some() || release_untracked) => {
                        if let Err(message) = preserve_finalized_checkout_before_removal(
                            store_try, run, task_row.as_ref(), decision, true, release_untracked,
                        ) {
                            mark_removal_failed();
                            log_reclaim_stop(
                                &wt_try.path,
                                &message,
                                &format!(
                                    "[{PREFRONTAL_MODULE_ID}] ERROR: finalized worktree removal REFUSED for {}: {message}; directory and branch retained for reclaim",
                                    wt_try.path
                                ),
                            );
                            persist_worktree_cleanup_result(
                                store_try, &task_id_try, &wt_try, intent_version,
                                Some(&message), Some(&message), validate_integration, now_ms(),
                            );
                            return None;
                        }
                        preserved_unintegrated = Some("uncommitted_changes");
                    }
                    LeftoverDecision::Keep { decision, settled } => {
                        if let Some(refusal) = &retry_refusal { *refusal.lock().unwrap() = "uncommitted_changes".into(); }
                        let paths = crate::worktree::authored_reclaim_leftovers(&wt_try.path, &wt_try.repo_root)
                            .map(|leftovers| leftovers.into_iter().map(|entry| entry.path).collect::<Vec<_>>())
                            .unwrap_or_default();
                        let message = kept_worktree_refusal(
                            &task_id_try,
                            decision,
                            settled,
                            &wt_try.branch,
                            &paths,
                        );
                        log_reclaim_stop(
                            &wt_try.path,
                            &message,
                            &format!(
                                "[{PREFRONTAL_MODULE_ID}] WARN: finalized worktree kept for {}: {message}",
                                wt_try.path
                            ),
                        );
                        persist_worktree_cleanup_result(
                            store_try,
                            &task_id_try,
                            &wt_try,
                            intent_version,
                            Some(&message),
                            Some(&message),
                            validate_integration,
                            now_ms(),
                        );
                        *kept_try.lock().expect("kept worktree slot poisoned") =
                            Some(KeptLeftovers { decision, settled, paths, beyond_patch });
                        return None;
                    }
                }
            }
            ReclaimVerdict::Finalize(FinalizeVerdict::AlreadyReclaimed) => {
                // Directory and branch both gone: the cleanup goal is
                // already met. Persist COMPLETION (not an error) so the
                // reclaim cadence stops re-scheduling this task; the old
                // refusal here retried gone directories ~24x/hour forever.
                persist_worktree_cleanup_result(
                    store_try,
                    &task_id_try,
                    &wt_try,
                    intent_version,
                    None,
                    None,
                    validate_integration,
                    now_ms(),
                );
                return None;
            }
            ReclaimVerdict::Finalize(FinalizeVerdict::Reject { code, .. })
                if (fresh.finalized_at.is_some() || release_untracked)
                    && matches!(code, "commits_not_integrated" | "uncommitted_changes") =>
            {
                // The owner already settled this task, so commits or output
                // that never reached the parent are kept in Git (the task
                // branch, then the reclaimed ref) instead of in the checkout.
                let task_row = store_try.get_task(&task_id_try).ok().flatten();
                if let Err(message) = preserve_finalized_checkout_before_removal(
                    store_try, run, task_row.as_ref(), "finalized",
                    code == "uncommitted_changes",
                    release_untracked,
                ) {
                    mark_removal_failed();
                    log_reclaim_stop(
                        &wt_try.path,
                        &message,
                        &format!(
                            "[{PREFRONTAL_MODULE_ID}] ERROR: finalized worktree removal REFUSED for {}: {message}; directory and branch retained for reclaim",
                            wt_try.path
                        ),
                    );
                    persist_worktree_cleanup_result(
                        store_try, &task_id_try, &wt_try, cleanup_version,
                        Some(&message), Some(&message), validate_integration, now_ms(),
                    );
                    return None;
                }
                preserved_unintegrated = Some(code);
            }
            ReclaimVerdict::Finalize(FinalizeVerdict::Reject { code, error }) => {
                if let Some(refusal) = &retry_refusal { *refusal.lock().unwrap() = code.into(); }
                let message = format!("{code}: {error}");
                if let Some(husk) = reclaim_husk_after_git_failure(
                    store_try,
                    &task_id_try,
                    &wt_try,
                    delete_branch,
                    &mut cleanup_version,
                    code,
                    &error,
                ) {
                    if husk.removed {
                        if let Some(husk_error) = husk.error.as_deref() {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] WARN: husk cleanup for {} removed the directory but reported: {}",
                                wt_try.path, husk_error
                            );
                        }
                        persist_worktree_cleanup_result(
                            store_try,
                            &task_id_try,
                            &wt_try,
                            cleanup_version,
                            None,
                            None,
                            validate_integration,
                            now_ms(),
                        );
                        return None;
                    }
                }
                // A genuinely held worktree refuses with the same reason on
                // every reclaim pass. The in-memory throttle logs it once per
                // process, again when the reason changes, and otherwise at
                // most hourly with a count, so a refusal recorded before a
                // restart is never silent in the new process.
                mark_removal_failed();
                if code == "worktree_head_mismatch" {
                    log_kept_worktree_head_mismatch(&wt_try.path, &message);
                } else if code == "worktree_operation_in_progress" {
                    log_worktree_operation_in_progress_once(&wt_try.path);
                } else {
                    log_reclaim_stop(
                        &wt_try.path,
                        &message,
                        &format!(
                            "[{PREFRONTAL_MODULE_ID}] ERROR: finalized worktree removal REFUSED after teardown claim for {}: {message}; directory and branch retained for reclaim",
                            wt_try.path
                        ),
                    );
                }
                persist_worktree_cleanup_result(
                    store_try,
                    &task_id_try,
                    &wt_try,
                    cleanup_version,
                    Some(&message),
                    Some(&message),
                    validate_integration,
                    now_ms(),
                );
                return None;
            }
            ReclaimVerdict::Finalize(FinalizeVerdict::Accept) => {}
        }
    } else if !filesystem_only && !clean_mismatch && !resume_branch_cleanup {
        // An explicit discard, cancel, or release removes the checkout and
        // deletes the branch. Keep a readable patch beside the task output
        // (best effort), then commit the uncommitted work onto the task
        // branch so the tip recorded below in the reclaimed ref carries it.
        // If that commit cannot be made, keep the checkout and branch.
        preserve_discarded_leftovers(
            store_try,
            &task_id_try,
            &wt_try,
        );
        if let Err(message) =
            preserve_cancelled_checkout_before_removal(&task_id_try, &wt_try, release_untracked)
        {
            mark_removal_failed();
            if message.starts_with("worktree_head_mismatch:") {
                log_kept_worktree_head_mismatch(&wt_try.path, &message);
            } else {
                log_reclaim_stop(
                    &wt_try.path,
                    &message,
                    &format!(
                        "[{PREFRONTAL_MODULE_ID}] ERROR: worktree removal ({reason}) REFUSED for {}: {message}; directory and branch retained for reclaim",
                        wt_try.path
                    ),
                );
            }
            persist_worktree_cleanup_result(
                store_try,
                &task_id_try,
                &wt_try,
                cleanup_version,
                Some(&message),
                Some(&message),
                validate_integration,
                now_ms(),
            );
            *refused_try.lock().expect("refused worktree slot poisoned") =
                Some(message);
            return None;
        }
    }
    if !filesystem_only && delete_branch {
        match preserve_task_tip_before_branch_deletion(
            store_try, &task_id_try, &wt_try, &mut cleanup_version, clean_mismatch, now_ms(),
        ) { Ok(tip) => kept_tip = tip, Err(error) => {
            // A lost worktree-version fence is a concurrent write, retried on
            // the next pass; any other failure to record the tip backs off.
            let fence_lost = store_try.get_task(&task_id_try).ok().flatten()
                .is_some_and(|task| task.worktree_version != cleanup_version);
            if !fence_lost {
                mark_removal_failed();
            }
            persist_worktree_cleanup_result(
                store_try, &task_id_try, &wt_try, cleanup_version,
                Some(&error), Some(&error), validate_integration, now_ms(),
            );
            return None;
        } }
        if let Some(code) = preserved_unintegrated {
            let reference = crate::worktree::reclaimed_delivery_ref(&task_id_try);
            let tip = crate::worktree::reclaim_ref_tip(&wt_try.repo_root, &reference);
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] INFO: finalized task {task_id_try} held work not integrated ({code}); removing {} with its branch tip {} kept at {reference}",
                wt_try.path,
                tip.as_deref().unwrap_or("(no commits beyond the base)")
            );
        }
    }

    log_removed_checkout_files(task_id_try, &released_paths);
    Some((cleanup_version, kept_tip))
}

fn persist_scheduled_worktree_removal_result(
    store_try: &AlfonsoCoreStore, run: &ScheduledWorktreeRemoval, filesystem_only: bool,
    cleanup_version: i64, res: crate::worktree::WorktreeRemovalResult,
    mark_removal_failed: &impl Fn(),
) -> bool {
    let ScheduledWorktreeRemoval {
        task_id: task_id_try, wt: wt_try, delete_branch, validate_integration, reason, ..
    } = run;
    let delete_branch = *delete_branch;
    let validate_integration = *validate_integration;
    // A filesystem-only cleanup has no verified repository for branch
    // deletion. Completing the directory removal leaves repository refs alone.
    let complete = res.removed && (filesystem_only || !delete_branch || res.branch_deleted);
    if complete {
        reclaim_stop_log_throttle()
            .lock()
            .expect("reclaim stop log poisoned")
            .clear(&wt_try.path);
        persist_worktree_cleanup_result(
            store_try,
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

    let error = res.error.unwrap_or_else(|| {
        if res.removed && delete_branch && !res.branch_deleted {
            "worktree directory removed but branch deletion failed".to_string()
        } else {
            "worktree directory removal failed".to_string()
        }
    });
    mark_removal_failed();
    if error.starts_with("worktree_head_mismatch:") {
        log_kept_worktree_head_mismatch(&wt_try.path, &error);
    } else if !crate::worktree::is_operator_lock_refusal(&error) {
        log_reclaim_stop(
            &wt_try.path,
            &format!("incomplete: {error}"),
            &format!(
                "[{PREFRONTAL_MODULE_ID}] WARN: worktree removal ({reason}) incomplete for {}: removed={}, branch_deleted={}, error={error}",
                wt_try.path, res.removed, res.branch_deleted
            ),
        );
    }
    persist_worktree_cleanup_result(
        store_try,
        &task_id_try,
        &wt_try,
        cleanup_version,
        Some(&error),
        None,
        validate_integration,
        now_ms(),
    );
    true
}

/// If recovery cannot obtain the task and slot locks for this long, it records a pending-guard
/// state without touching the directory. The original git/filesystem operation remains the only
/// owner until its blocking job finishes and releases both locks.
const POOL_GUARD_ESCALATION_MS: i64 = 10 * 60_000;

/// Ready slots beyond the global `size` cap. Slots are kept in `order` of their repositories
/// (newest slot first within one repository); slots of a repository missing from `order`, or
/// failing `keepable` (for example a retired root, drained anyway), are never kept.
fn excess_ready_pool_slots(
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
        (rank.unwrap_or(usize::MAX), std::cmp::Reverse(row.created_at), row.pool_id)
    });
    let keep = usize::try_from(size.max(0)).unwrap_or(usize::MAX);
    ready
        .into_iter()
        .enumerate()
        .filter(|(index, (rank, _))| rank.is_none() || *index >= keep)
        .map(|(_, (_, row))| row.pool_id)
        .collect()
}


/// Revival keeps a used checkout's node_modules and refuses one whose store lacks a
/// lock-required package (`worktree_node_replacement_refused`), because the worker's processes
/// may still be reading it. When the task has no live run (its state is terminal) and the
/// process probe finds no process with its working directory inside the checkout, the tree is
/// replaced the way a fresh checkout is hydrated: a clone from a complete source, or a frozen
/// install. A non-terminal state, a live process, or a process probe that cannot answer
/// returns `refusal` unchanged. Called at most once per readiness pass.
fn repair_stale_revival_dependencies(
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
            Ok(Some(pid)) => Some(format!("live process pid={pid} has cwd inside the worktree")),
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



/// The last static reclaim refusal reason recorded in `worktree_json`, if any. It is a record
/// for operators reading the row; whether a refusal is logged is decided by the in-memory
/// `log_reclaim_stop` throttle, so a refusal recorded before a restart still logs once after it.
pub fn last_worktree_refusal_log_reason(store: &AlfonsoCoreStore, task_id: &str) -> Option<String> {
    store
        .get_task(task_id)
        .ok()
        .flatten()
        .and_then(|task| worktree_cleanup_value(&task, "cleanupRefusedLogReason"))
        .and_then(|value| value.as_str().map(str::to_string))
}

/// Per-worktree throttle for every point where an admitted reclaim stops without removing the
/// directory. It is separate from the teardown-claim throttle because a successful teardown
/// claim clears that one on every pass, which would re-log a validation refusal each time.
fn reclaim_stop_log_throttle() -> &'static Mutex<crate::worktree::TeardownRefusalLogThrottle> {
    static THROTTLE: std::sync::OnceLock<Mutex<crate::worktree::TeardownRefusalLogThrottle>> =
        std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("worktree.reclaim_stop_log", &THROTTLE)
}

fn note_scheduled_cleanup_deferral(path: &str, refusal: Option<&Mutex<String>>, reason: &str) {
    if let Some(refusal) = refusal { *refusal.lock().unwrap() = reason.into(); }
    log_reclaim_stop(path, reason, &format!("[{PREFRONTAL_MODULE_ID}] INFO: worktree cleanup deferred path={path}: {reason}"));
}

/// Log one stop of an admitted reclaim: the first time in this process, again when `reason`
/// changes, and otherwise at most hourly with the number of identical stops left unlogged.
pub fn log_reclaim_stop(worktree_path: &str, reason: &str, line: &str) {
    log_reclaim_stop_at(worktree_path, reason, line, now_ms());
}

fn log_kept_worktree_head_mismatch(worktree_path: &str, message: &str) {
    static LOGGED: std::sync::OnceLock<Mutex<HashSet<String>>> = std::sync::OnceLock::new();
    if prefrontal_core::held_memory::once("worktree.head_mismatch_log", &LOGGED).lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()).insert(worktree_path.to_string())
    {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: finalized worktree kept for {worktree_path}: {message}"
        );
    }
}

fn log_worktree_operation_in_progress_once(worktree_path: &str) {
    static LOGGED: std::sync::OnceLock<Mutex<HashSet<String>>> = std::sync::OnceLock::new();
    if prefrontal_core::held_memory::once("worktree.git_operation_log", &LOGGED).lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()).insert(worktree_path.to_string())
    {
        emit_reclaim_stop_log(format!(
            "[{PREFRONTAL_MODULE_ID}] WARN: finalized worktree removal deferred for {worktree_path}: Git operation in progress; reclaim will retry"
        ));
    }
}

/// Pool adoption transfers the path to the task row atomically with consuming the slot. Until
/// then, non-consumed slots own their checkouts; afterward any unfinalized task still vetoes removal.
fn finalized_mismatched_checkout_in_use(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    task_owners: &$crate::worktree_runtime::checkout_owners::CheckoutTaskOwners,
) -> Result<bool, String> {
    if worktree_path_held_by_live_pool_slot(store, worktree) {
        return Ok(true);
    }
    let canonical = std::fs::canonicalize(&worktree.path).map_err(|error| error.to_string())?;
    // A retained task pointer may use an alias even though pool slots are recorded by their
    // original path. Consumed rows no longer own a checkout; the adopting task does.
    for slot in store.list_worktree_pool_slots(None).map_err(|error| error.to_string())? {
        if slot.state == WorktreePoolState::Consumed { continue; }
        match std::fs::canonicalize(&slot.path) {
            Ok(path) if path == canonical => return Ok(true),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.to_string()),
        }
    }
    task_owners.in_use(store, task_id, &worktree.path, &canonical)
}

fn keep_finalized_mismatched_checkout(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    worktree: &crate::worktree::TaskWorktree,
    expected_worktree_version: i64,
    task_owners: &$crate::worktree_runtime::checkout_owners::CheckoutTaskOwners,
) -> Option<String> {
    if task.finalized_at.is_none() { return None; }
    // A directory without its own Git link is reclaimed filesystem-only, and running Git
    // there would search its parent folders for some other repository.
    if !std::path::Path::new(&worktree.path).join(".git").exists() { return None; }
    let refusal = crate::worktree::require_worktree_branch_ready(worktree, "finalize the task worktree").err()?;
    if refusal.code != "worktree_head_mismatch"
        || !finalized_mismatched_checkout_in_use(store, &task.background_task_id, worktree, task_owners).unwrap_or(true)
    {
        return None;
    }
    let message = refusal.to_string();
    log_kept_worktree_head_mismatch(&worktree.path, &message);
    persist_worktree_cleanup_result(
        store, &task.background_task_id, worktree, expected_worktree_version,
        Some(&message), Some(&message), worktree_cleanup_requires_validation(task), now_ms(),
    );
    Some(message)
}

fn log_reclaim_stop_at(worktree_path: &str, reason: &str, line: &str, now: i64) {
    let decision = reclaim_stop_log_throttle()
        .lock()
        .expect("reclaim stop log poisoned")
        .record(worktree_path, reason, now);
    let Some(suppressed) = decision else {
        return;
    };
    let line = if suppressed > 0 {
        format!("{line} ({suppressed} identical stops since the last report were not logged)")
    } else {
        line.to_string()
    };
    emit_reclaim_stop_log(line);
}

fn emit_reclaim_stop_log(line: String) {
    eprintln!("{line}");
    #[cfg(any(test, feature = "test-support"))]
    WORKTREE_RECLAIM_STOP_LOGS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(line);
}

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_CAS_INTERFERENCE: Mutex<std::collections::BTreeMap<String, usize>> =
    Mutex::new(std::collections::BTreeMap::new());

$crate::worktree_reclaim_admission_log_items!();

#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_WIP_COMMIT_FAILURE: Mutex<Option<ForcedReclaimWipCommitFailure>> = Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_BRANCH_READY_ERROR_IDENTITY_BREAK: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_BRANCH_READY_IDENTITY_REFUSALS: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
pub struct ForcedReclaimWipCommitFailure {
    pub path: String,
    pub remaining: usize,
    pub error: String,
}

fn commit_reclaim_worktree_changes(worktree_path: &str, task_id: &str, base_sha: &str) -> crate::worktree::WipCommitOutcome {
    #[cfg(any(test, feature = "test-support"))]
    {
        let mut forced = RECLAIM_WIP_COMMIT_FAILURE
            .lock()
            .expect("reclaim WIP failure hook poisoned");
        let error = forced.as_mut().and_then(|failure| {
            if failure.path == worktree_path && failure.remaining > 0 {
                failure.remaining -= 1;
                Some(failure.error.clone())
            } else {
                None
            }
        });
        if forced
            .as_ref()
            .is_some_and(|failure| failure.remaining == 0)
        {
            forced.take();
        }
        if let Some(error) = error {
            return crate::worktree::WipCommitOutcome::Failed(error);
        }
    }
    crate::worktree::commit_worktree_changes_with_base(worktree_path, task_id, Some(base_sha))
}

/// Test-only race injection: advance the worktree version immediately before a caller's write.
/// Production builds compile this helper to a no-op, while focused tests can force a real Lost
/// outcome without relying on scheduler timing.
fn maybe_interfere_worktree_cas(_store: &AlfonsoCoreStore, _task_id: &str) {
    #[cfg(any(test, feature = "test-support"))]
    if {
        let mut remaining = WORKTREE_CAS_INTERFERENCE.lock().unwrap();
        let count = remaining.get_mut(_task_id);
        if let Some(count) = count {
            *count -= 1;
            if *count == 0 {
                remaining.remove(_task_id);
            }
            true
        } else {
            false
        }
    }
    {
        if let Ok(Some(task)) = _store.get_task(_task_id) {
            if let Some(worktree_json) = task.worktree_json.as_deref() {
                let _ =
                    _store.set_worktree(_task_id, worktree_json, task.worktree_version, now_ms());
            }
        }
    }
}

/// Cleanup metadata is not part of the launch-time TaskWorktree. Preserve the
/// uncarried-file hold for the same checkout and the tip only for the same run.
fn carry_recorded_worktree_tip(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    value: &mut Value,
) {
    let Some(task) = store.get_task(task_id).ok().flatten() else { return; };
    let Some(record) = task.worktree_json.as_deref().and_then(|raw| serde_json::from_str::<Value>(raw).ok()) else { return; };
    if record["path"] != worktree.path || record["branch"] != worktree.branch
        || record["repoRoot"] != worktree.repo_root || record["baseSha"] != worktree.base_sha
    { return; }
    if let Some(hold) = record.get("uncarriedReclaimHold") {
        value["uncarriedReclaimHold"] = hold.clone();
    }
    if record["tipRunStartedAt"].as_i64() != Some(task.started_at.unwrap_or(task.time_created)) { return; }
    for key in ["tipSha", "tipRunStartedAt", "tipRecordedAt"] {
        if let Some(field) = record.get(key) { value[key] = field.clone(); }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub static FAIL_AFTER_TASK_TIP_RECORD: Mutex<Option<String>> = Mutex::new(None);

/// Commit the observed tip to the store, then keep the object reachable, before
/// any branch deletion, which must then expect the returned tip.
/// On a crash between the writes the original branch still
/// holds the object; on a retry the store CAS and update-ref are safe to repeat.
fn preserve_task_tip_before_branch_deletion(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    expected_worktree_version: &mut i64,
    preserve_base_tip: bool,
    now: i64,
) -> Result<Option<String>, String> {
    let task = store.get_task(task_id).map_err(|error| error.to_string())?
        .ok_or_else(|| "task disappeared before tip recording".to_string())?;
    if task.worktree_version != *expected_worktree_version {
        return Err("worktree changed before tip recording; branch retained".into());
    }
    let mut value: Value = serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
        .map_err(|error| error.to_string())?;
    if value["path"] != worktree.path || value["branch"] != worktree.branch
        || value["repoRoot"] != worktree.repo_root || value["baseSha"] != worktree.base_sha
    {
        return Err("worktree identity changed before tip recording; branch retained".into());
    }
    let tip = crate::worktree::task_branch_tip_for_cleanup(worktree).map_err(|error| error.to_string())?;
    let Some(tip) = tip else {
        // Older records can have an already-reaped branch and no tip. There is
        // no branch left to delete, and cleanup must not invent provenance.
        return Ok(None);
    };
    value["tipSha"] = json!(tip);
    value["tipRunStartedAt"] = json!(task.started_at.unwrap_or(task.time_created));
    value["tipRecordedAt"] = json!(now);
    match store.set_worktree(task_id, &value.to_string(), *expected_worktree_version, now)
        .map_err(|error| error.to_string())?
    {
        WorktreeCasOutcome::Applied { new_version } => *expected_worktree_version = new_version,
        WorktreeCasOutcome::Lost { .. } => return Err("tip recording lost its worktree fence; branch retained".into()),
    }
    #[cfg(any(test, feature = "test-support"))]
    {
        let mut target = FAIL_AFTER_TASK_TIP_RECORD.lock().expect("tip record hook poisoned");
        if target.as_deref() == Some(task_id) {
            target.take();
            return Err("injected failure after durable tip recording".into());
        }
    }
    // A mismatched detached HEAD may rely on this ref even when the task never advanced
    // beyond its base. The branch is about to disappear, so its reachability alone is not enough.
    if preserve_base_tip || tip != worktree.base_sha {
        crate::worktree::preserve_reclaimed_delivery(&worktree.repo_root, task_id, &tip)
            .map_err(|error| error.to_string())?;
    }
    Ok(Some(tip))
}

pub fn persist_worktree_cleanup_intent(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    expected_worktree_version: i64,
    validate_integration: bool,
    now: i64,
) -> Option<i64> {
    let Some(mut value) = worktree_cleanup_json(worktree, validate_integration) else {
        return None;
    };
    carry_recorded_worktree_tip(store, task_id, worktree, &mut value);
    value.as_object_mut().unwrap().remove("cleanupCompletedAt");
    // Carry the last recorded refusal reason across the intent write, which otherwise
    // rebuilds worktree_json from the worktree alone and would drop it.
    if let Some(reason) = last_worktree_refusal_log_reason(store, task_id) {
        value
            .as_object_mut()
            .unwrap()
            .insert("cleanupRefusedLogReason".to_string(), json!(reason));
    }
    maybe_interfere_worktree_cas(store, task_id);
    match store.set_worktree(task_id, &value.to_string(), expected_worktree_version, now) {
        Ok(WorktreeCasOutcome::Applied { new_version }) => Some(new_version),
        Ok(WorktreeCasOutcome::Lost { current }) => {
            crate::worktree_runtime::cache_diagnostics::record(task_id, Path::new(&worktree.path), "cleanup_intent", "cleanup_cas_lost", "cleanup intent yielded to a newer version");
            match store.get_task(task_id) {
                Ok(Some(fresh)) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worktree cleanup intent for {task_id} yielded to newer write (version {current}, fresh {})",
                    fresh.worktree_version
                ),
                Ok(None) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worktree cleanup intent for {task_id} yielded because the task no longer exists"
                ),
                Err(e) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worktree cleanup intent for {task_id} yielded after CAS loss; re-read failed: {e}"
                ),
            }
            None
        }
        Err(e) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] ERROR: could not persist worktree cleanup intent for {task_id}: {e}"
            );
            None
        }
    }
}

pub fn persist_worktree_cleanup_result(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    expected_worktree_version: i64,
    error: Option<&str>,
    // When this result records a validation REFUSAL, its reason is recorded beside the
    // error. None for every non-refusal write (the recorded reason, if any, is carried
    // over unchanged).
    refused_log_reason: Option<&str>,
    validate_integration: bool,
    now: i64,
) -> Option<i64> {
    let Some(mut value) = worktree_cleanup_json(worktree, validate_integration) else {
        return None;
    };
    carry_recorded_worktree_tip(store, task_id, worktree, &mut value);
    let object = value.as_object_mut().unwrap();
    match error {
        Some(message) => {
            object.insert("cleanupFailedAt".to_string(), json!(now));
            object.insert("cleanupError".to_string(), json!(message));
            object.remove("cleanupCompletedAt");
            match refused_log_reason {
                Some(reason) => {
                    object.insert("cleanupRefusedLogReason".to_string(), json!(reason));
                }
                None => {
                    // A non-refusal error write must not wipe the refusal anchor.
                    if let Some(reason) = last_worktree_refusal_log_reason(store, task_id) {
                        object.insert("cleanupRefusedLogReason".to_string(), json!(reason));
                    }
                }
            }
        }
        None => {
            object.insert("cleanupCompletedAt".to_string(), json!(now));
            object.remove("cleanupFailedAt");
            object.remove("cleanupError");
            // Cleanup completed: the refusal state is over, so a FUTURE refusal logs fresh.
            object.remove("cleanupRefusedLogReason");
        }
    }
    maybe_interfere_worktree_cas(store, task_id);
    match store.set_worktree(task_id, &value.to_string(), expected_worktree_version, now) {
        Ok(WorktreeCasOutcome::Applied { new_version }) => Some(new_version),
        Ok(WorktreeCasOutcome::Lost { current }) => {
            crate::worktree_runtime::cache_diagnostics::record(task_id, Path::new(&worktree.path), "cleanup_result", "cleanup_cas_lost", "cleanup result yielded to a newer version");
            match store.get_task(task_id) {
                Ok(Some(fresh)) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worktree cleanup result for {task_id} yielded to newer write (version {current}, fresh {})",
                    fresh.worktree_version
                ),
                Ok(None) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worktree cleanup result for {task_id} yielded because the task no longer exists"
                ),
                Err(e) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] worktree cleanup result for {task_id} yielded after CAS loss; re-read failed: {e}"
                ),
            }
            None
        }
        Err(e) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] ERROR: could not persist worktree cleanup result for {task_id}: {e}"
            );
            None
        }
    }
}

/// Whether the inactivity backstop may reclaim a task's worktree DIRECTORY (branch always
/// kept). Only inactive tasks qualify: terminal (completed/error/cancelled/interrupt: awaiting
/// an explicit finalize that never came) or detached (dead worker, promptable later: a revival
/// re-materializes the directory from the branch via `ensure_worktree_ready`). Live states
/// (pending/starting/running/completing) are never reclaimed. Completed deliveries receive a
/// longer window because review latency is human-variable; other terminal work keeps the short
/// cleanup window, except resumable failures retained through their reset and review grace.
/// Interrupted attempts use the no-reset recovery window, or become immediately reclaimable
/// once a retry has carried their work. Branches and preserved refs still retain that work.
/// Inactivity is anchored on the row's last movement:
/// max(completed_at, time_updated).
pub fn worktree_reclaim_due(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    now: i64,
    inactive_timeout_ms: i64,
    review_grace_ms: i64,
) -> bool {
    if worktree_manual_recovery_required(task) || uncarried_files_retain_checkout(store, task) {
        return false;
    }
    if inactive_timeout_ms <= 0 {
        return false; // explicit opt-out: a non-positive timeout disables the backstop entirely
    }
    if interrupted_attempt_carried(store, task) {
        return true;
    }
    if worktree_resume_retention_active(store, task, now, review_grace_ms) {
        return false;
    }
    let annotation = task_annotation_for_reclaim(task);
    let settled = annotation.terminal
        || task
            .task_state
            .as_deref()
            .and_then(prefrontal_core::manager::task_state::parse_state_token)
            .is_some_and(|state| state.is_detached());
    if !settled {
        return false;
    }
    let timeout = crate::worktree_reclaim::reclaim_inactivity_window_ms(
        Some(&annotation),
        inactive_timeout_ms,
        review_grace_ms,
    );
    let anchor = task.completed_at.unwrap_or(0).max(task.time_updated);
    now.saturating_sub(anchor) >= timeout
}

/// A resumable failure needs its original tool root for the next prompt; build output can be rebuilt.
/// Keep the checkout until the provider reset plus review grace; when no reset is known, allow a day
/// after the failure before falling back to normal inactivity admission. Explicit disposition
/// wins over these signals, and an old quota record must not retain a later run's delivery.
/// Interrupted attempts retain the checkout through the no-reset window even when the host
/// did not mark the session resumable. Idle build output has a separate, shorter sweep window.
pub fn worktree_resume_retention_active(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    now: i64,
    review_grace_ms: i64,
) -> bool {
    if task.finalized_at.is_some()
        || task.terminal_reason.as_deref() == Some("cancelled")
        || !task_is_terminal_for_worktree_reclaim(task)
    {
        return false;
    }
    let interrupted = task.public_state_token() == "interrupt";
    if interrupted && interrupted_attempt_carried(store, task) {
        return false;
    }
    let quota = broca_quota_record(task).filter(|record| {
        !task.started_at.zip(record.get("observedAt").and_then(Value::as_i64))
            .is_some_and(|(started, observed)| observed < started)
    });
    let provider_cutoff = task.terminal_reason.as_deref()
        == Some(crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED);
    if quota.is_none() && !provider_cutoff && !task.resume_allowed && !interrupted {
        return false;
    }
    let failure_at = task.completed_at.unwrap_or(task.time_updated);
    let reset_at = if interrupted { None } else { quota.as_ref()
        .and_then(|record| record.get("resetsAtMs").and_then(Value::as_i64))
        .or_else(|| {
            if !provider_cutoff {
                return None;
            }
            let quota = task.last_error.as_deref()
                .and_then(crate::worker_liveness::parse_host_rate_limit_text)?;
            let delay_ms = i64::try_from(quota.retry_after_secs).unwrap_or(i64::MAX)
                .saturating_mul(1_000);
            Some(failure_at.saturating_add(delay_ms))
        }) };
    let deadline = reset_at
        .map(|reset| reset.saturating_add(review_grace_ms))
        .unwrap_or_else(|| failure_at.saturating_add(24 * 60 * 60_000));
    now < deadline
}

pub use $crate::worktree_runtime::{interrupted_attempt_carried, terminal_cache_task};

fn task_terminal_class_for_worktree_reclaim(
    task: &ManagerTaskRecord,
) -> Option<crate::worktree_reclaim::TerminalClass> {
    task.task_state.as_deref()
    .and_then(prefrontal_core::manager::task_state::parse_state_token)
    .or_else(|| prefrontal_core::manager::task_state::parse_state_token(&task.status_snapshot))
    .and_then(|state| {
        state.is_terminal().then_some(
            if matches!(
                state,
                prefrontal_core::manager::task_state::CanonicalTaskState::Completed
            ) {
                crate::worktree_reclaim::TerminalClass::Completed
            } else {
                crate::worktree_reclaim::TerminalClass::Other
            },
        )
    })
}

fn task_is_terminal_for_worktree_reclaim(task: &ManagerTaskRecord) -> bool {
    task_terminal_class_for_worktree_reclaim(task).is_some()
}

pub fn task_annotation_for_reclaim(
    task: &ManagerTaskRecord,
) -> crate::worktree_reclaim::TaskAnnotation {
    let terminal_class = task_terminal_class_for_worktree_reclaim(task);
    crate::worktree_reclaim::TaskAnnotation {
        task_state_read: task
            .task_state
            .clone()
            .unwrap_or_else(|| task.status_snapshot.clone()),
        terminal: terminal_class.is_some(),
        terminal_class,
        finalized: task.finalized_at.is_some(),
        worktree: parse_worktree(task),
    }
}

fn evidence_consult_lookup(
    store: &AlfonsoCoreStore,
    candidate: &crate::disk_truth::EvidenceWorktreeCandidate,
) -> crate::worktree_reclaim::EvidenceConsultLookup {
    match ConsultStore::get_consult(store, &candidate.consult_id) {
        Ok(Some(consult)) => crate::worktree_reclaim::EvidenceConsultLookup::Present {
            terminal: consult.phase.is_terminal(),
            phase: consult.phase.token().to_string(),
        },
        Ok(None) => crate::worktree_reclaim::EvidenceConsultLookup::Absent,
        Err(error) => {
            crate::worktree_reclaim::EvidenceConsultLookup::LookupFailed(error.to_string())
        }
    }
}

/// Resumable failures retain their checkout through recovery, but only keep build output briefly.
pub const PARKED_BUILD_OUTPUT_GRACE_MS: i64 = 5 * 60_000;
pub const TERMINAL_CACHE_IDLE_MS: i64 = 60 * 60_000;

const TERMINAL_CACHE_SWEEP_CHUNK: usize = 32;
/// Keep the entire pass, including process sampling, store reads and admission checks, off
/// request workers. Share the removal slot with checkout and evidence cleanup; the runtime
/// handle then drives checkout ownership lookups with the pass polled on a blocking thread.
/// Move the slot into the closure so cancellation cannot release it while deletion still runs.
pub async fn run_terminal_cache_pass<F, Fut, T>(config: crate::worktree::WorktreesConfig, run: F) -> Option<T>
where
    F: FnOnce(TerminalCachePass) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send,
    T: Send + 'static,
{
    if !config.build_output_cleanup.enabled { return None; }
    let slot = worktree_removal_permits().acquire_owned().await.ok()?;
    let runtime = tokio::runtime::Handle::current();
    let joined = tokio::task::spawn_blocking($crate::worktree_runtime::janitor::project_io::wrap_blocking(move || runtime.block_on(async move {
        let pass = TerminalCachePass::begin(&config, slot);
        Some(run(pass).await)
    }))).await;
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
    visited: usize,
    max_checkouts: usize,
    budget: Duration,
    processes: Arc<crate::worktree_runtime::activity::ProcessSnapshot>,
}

impl TerminalCachePass {
    /// Sample processes only after the caller has acquired the cleanup slot and moved off workers.
    fn begin(config: &crate::worktree::WorktreesConfig, slot: tokio::sync::OwnedSemaphorePermit) -> Self {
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

    fn exhausted(&self) -> bool {
        self.visited >= self.max_checkouts || self.started.elapsed() >= self.budget
    }

    /// Purge one checkout on the pass's blocking thread, counting it against this pass. The task must
    /// still be in the run that `run_anchor` names and still terminal; otherwise nothing happens.
    #[allow(clippy::too_many_arguments)]
    fn purge(
        &mut self,
        guard: WorktreeOpGuard,
        store: Arc<AlfonsoCoreStore>,
        task_id: String,
        run_anchor: i64,
        mut candidate: Option<crate::disk_truth::DiskTruthCandidate>,
        now: i64,
        config: crate::worktree::WorktreesConfig,
        mode: TerminalCachePurgeMode,
    ) -> (CachePurgeAttempt, Option<crate::disk_truth::DiskTruthCandidate>) {
        self.visited += 1;
        #[cfg(any(test, feature = "test-support"))]
        observe_terminal_cache_pass(&config);
        let _guard = guard;
        // The task may have been restarted, and even finished again, after this pass chose
        // it. Purge only while it is still in the run identified by `run_anchor` and that
        // run is still terminal; otherwise a newer run's output would be deleted under the
        // old run's eligibility.
        let Some(task) = terminal_cache_task(&store, &task_id, task_is_terminal_for_worktree_reclaim).filter(|current| {
            current.started_at.unwrap_or(current.time_created) == run_anchor
                && task_is_terminal_for_worktree_reclaim(current)
        }) else {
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
struct CachePurgeAttempt {
    bytes: u64,
    #[cfg(any(test, feature = "test-support"))]
    removed: usize,
    retry: Option<crate::worktree_runtime::cache_timer::CachePurgeRetry>,
}

#[derive(Clone, Copy)]
enum TerminalCachePurgeMode { Scheduled, IdleSweep }

pub fn terminal_cache_sweep_due(task: &ManagerTaskRecord, now: i64, config: &crate::worktree::WorktreesConfig) -> bool {
    !worktree_manual_recovery_required(task)
        && crate::internal_docs::reclaim_hold(task.worktree_json.as_deref()).is_none()
        && config.inactive_timeout_ms > 0 && task_is_terminal_for_worktree_reclaim(task)
        && now.saturating_sub(task.completed_at.unwrap_or(0).max(task.time_updated)) >= TERMINAL_CACHE_IDLE_MS
}

fn terminal_cache_windows(store: &AlfonsoCoreStore, task: &ManagerTaskRecord, now: i64, config: &crate::worktree::WorktreesConfig) -> (i64, i64) {
    let inactive = if task.public_state_token() != "interrupt" && config.inactive_timeout_ms > 0 && worktree_resume_retention_active(store, task, now, config.review_grace_ms) {
        PARKED_BUILD_OUTPUT_GRACE_MS
    } else {
        config.inactive_timeout_ms
    };
    (inactive, config.review_grace_ms)
}

/// A completed current-run declaration no longer needs warm build output for review. Scheduled
/// cleanup without a declaration keeps the existing review grace; the idle-output sweep is separate.
pub fn terminal_worktree_cache_purge_due_in_store(store: &AlfonsoCoreStore, task: &ManagerTaskRecord, now: i64, config: &crate::worktree::WorktreesConfig) -> bool {
    if store.is_task_paused(&task.background_task_id).unwrap_or(true) { return false; }
    if worktree_manual_recovery_required(task) || crate::internal_docs::reclaim_hold(task.worktree_json.as_deref()).is_some() {
        return false;
    }
    if !task_is_terminal_for_worktree_reclaim(task) || config.inactive_timeout_ms <= 0 {
        return false;
    }
    if task.task_state.as_deref() == Some("completed") {
        let anchor = task.started_at.unwrap_or(task.time_created);
        let Ok(results) = store.list_task_result_declarations(&task.background_task_id) else { return false };
        if results.iter().any(|result| result.snapshotted_at >= anchor && result.result_text.as_deref().and_then(crate::finalization_contract::declaration_value).is_some()) {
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
        return worktree_reclaim_due(store, task, now, config.inactive_timeout_ms, config.review_grace_ms);
    }
    let (inactive, review) = terminal_cache_windows(store, task, now, config);
    let window = if task.task_state.as_deref() == Some("completed") { review } else { inactive };
    task_is_terminal_for_worktree_reclaim(task)
        && inactive > 0 && (interrupted_attempt_carried(store, task)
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
    let Some(task) = terminal_cache_task(store, task_id, task_is_terminal_for_worktree_reclaim) else { return 0 };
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
    let task_path = worktree.as_ref().map(|worktree| worktree.path.as_str()).unwrap_or_default();
    let skipped = |stage, reason, detail: &str| {
        crate::worktree_runtime::cache_diagnostics::record(task_id, Path::new(task_path), stage, reason, detail);
        CachePurgeAttempt::default()
    };
    if store.is_task_paused(task_id).unwrap_or(true) {
        return skipped("eligibility", "owner_paused", "the owner retains this worker's checkout and build output");
    }
    if let Some(candidate) = sweep_candidate.as_deref() {
        if crate::disk_truth::revalidate_candidate(candidate).is_err() {
            return skipped("candidate", "candidate_changed", "disk witness revalidation failed");
        }
    }
    if worktree_manual_recovery_required(task) { return skipped("eligibility", "manual_recovery", "manual recovery retains build output"); }
    if crate::internal_docs::reclaim_hold(task.worktree_json.as_deref()).is_some() { return skipped("eligibility", "uncarried_files", "uncarried files retain the checkout and its build output"); }
    let include_dependencies = matches!(mode, TerminalCachePurgeMode::IdleSweep) && terminal_cache_sweep_due(task, now, config);
    if !include_dependencies && !terminal_worktree_cache_purge_due_in_store(store, task, now, config) { return skipped("eligibility", "not_due", "task is not terminal or its retention window is open"); }
    let Some(worktree) = worktree.as_ref() else {
        return skipped("ownership", "worktree_unavailable", "no parseable worktree");
    };
    if finalized_git_free_husk(store, task, Path::new(&worktree.path)) { return CachePurgeAttempt::default(); }
    if let Some(candidate) = sweep_candidate.as_deref() {
        if !crate::worktree_reclaim::task_pointer_matches_candidate(candidate, worktree)
            .unwrap_or(false)
        {
            return skipped("ownership", "pointer_mismatch", "recorded path does not match disk candidate");
        }
    }
    if worktree_path_held_by_live_pool_slot(store, worktree) {
        return skipped("ownership", "pool_hold", "live pool slot or unavailable pool lookup");
    }
    // Scheduled completion cleanup has no enumerated candidate. Construct one from the configured
    // containers, never from the task's pointer alone: a corrupt pointer must not delete a parent.
    let owned_candidate = if sweep_candidate.is_none() {
        let root = config.root.as_deref().filter(|root| *root != "auto").map(PathBuf::from).unwrap_or_else(crate::worktree::default_worktree_root);
        crate::disk_truth::recorded_cache_candidate(&root, &config.reclaim_nested_containers.iter().map(PathBuf::from).collect::<Vec<_>>(), task_id, Path::new(&worktree.path)).ok()
    } else { None };
    let Some(candidate) = sweep_candidate.as_deref().or(owned_candidate.as_ref()) else { return skipped("ownership", "outside_container", "recorded checkout is not an owned cache candidate") };
    if crate::disk_truth::revalidate_candidate_identity(candidate).is_err() { return skipped("identity", "identity_changed", "candidate identity revalidation failed"); }
    // Taken before the scan, so anything written while git lists the checkout shows up as a
    // changed fingerprint on the next pass.
    let scan = cache_scan::Fingerprint::new(task, &worktree.path, include_dependencies);
    if scan.was_clean(task_id) {
        return skipped("selection", "unchanged_since_clean_scan", "an earlier scan found no build output and nothing has changed since");
    }
    if let Some(retry) = activity::cache_activity_before_discovery(task_id, Path::new(task_path), now, processes) {
        return CachePurgeAttempt { retry: Some(retry), ..Default::default() };
    }
    let Some(cache_directories) = crate::worktree::terminal_worktree_cache_directories_for_task(worktree, task_id) else {
        // Git could not list the checkout; that is no evidence it is clean, so try again next pass.
        return CachePurgeAttempt::default();
    };
    // The task can still be revived, so only output a revival gets back by itself is removed.
    let mut cache_directories = crate::worktree::revival_restored_build_output(&worktree.path, cache_directories);
    if !include_dependencies {
        // A finished checkout can seed a clone until its dependency trees age out.
        cache_directories.retain(|(name, _)| !crate::worktree::is_dependency_cache(name));
    }
    let seedable = crate::worktree::rust_seed::enabled(&worktree.repo_root, config, store);
    if cache_directories.is_empty() {
        if !seedable { crate::worktree::rust_seed::remove_disabled_seed(worktree); }
        scan.record_clean(task_id);
        return skipped("selection", "no_disposable_output", "no ignored untracked local cache roots");
    }
    if let Some(retry) = activity::cache_activity_after_discovery(task_id, Path::new(task_path), now, &cache_directories) {
        return CachePurgeAttempt { retry: Some(retry), ..Default::default() };
    }
    let cache_names = cache_directories
        .iter()
        .filter_map(|(name, _)| (!crate::worktree::is_dependency_cache(name)).then_some(name.as_str()))
        .collect::<HashSet<_>>();
    let Ok(mut value) = serde_json::from_str::<Value>(task.worktree_json.as_deref().unwrap_or("null")) else {
        return skipped("claim", "invalid_metadata", "cannot decode recorded worktree JSON");
    };
    // When claiming output for deletion, change only the hydration fields.
    // Keep cleanup intent, preserved tips and unrelated metadata intact; the
    // compare-and-swap still rejects a task version changed by another writer.
    value["hydratedPaths"] = json!(worktree.hydrated_paths.iter().filter(|path| !cache_names.contains(path.as_str())).collect::<Vec<_>>());
    let worktree_json = value.to_string();
    let (inactive, review) = match mode {
        TerminalCachePurgeMode::IdleSweep if !terminal_worktree_cache_purge_due_in_store(store, task, now, config) => (TERMINAL_CACHE_IDLE_MS, TERMINAL_CACHE_IDLE_MS),
        TerminalCachePurgeMode::Scheduled | TerminalCachePurgeMode::IdleSweep => {
            let (inactive, review) = terminal_cache_windows(store, task, now, config);
            let review = if task.task_state.as_deref() == Some("completed") && terminal_worktree_cache_purge_due_in_store(store, task, now, config) { 0 } else { review };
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
        Ok(WorktreeCasOutcome::Lost { .. }) | Err(_) => return skipped("claim", "claim_cas_lost", "cache claim lost its version fence or store failed"),
    };
    #[cfg(any(test, feature = "test-support"))]
    observe_terminal_cache_purge(task_id, TerminalCachePurgeStage::AfterClaim);
    if crate::disk_truth::revalidate_candidate_identity(candidate).is_err() {
        return skipped("identity", "identity_changed", "identity changed after cache claim");
    }
    // The operation guard excludes prompt/retry readiness through the terminal-to-running claim.
    // Recheck the generation as well, so an external lifecycle writer cannot use a stale claim.
    if !store.worktree_cache_claimed_task(task, claimed_version).ok().flatten().as_ref().is_some_and(task_is_terminal_for_worktree_reclaim) { return skipped("claim", "generation_changed", "task changed after cache claim"); }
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
        crate::worktree_runtime::cache_diagnostics::record(task_id, &Path::new(&worktree.path).join(name), "artifacts", "artifact_preservation_failed", "declared artifact could not be copied out");
    }
    let cache_directories = cache_directories
        .into_iter()
        .filter(|(name, _)| !preservation.retain.contains(name))
        .collect::<Vec<_>>();
    let result = crate::worktree::purge_task_build_output(worktree, task_id, task.completed_at.unwrap_or(task.time_updated), &cache_directories, seedable);
    for (name, bytes) in &result.deletions {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] INFO: idle worktree build output removed task_id={task_id} path={}/{name} bytes={bytes} ({} approximate free-space increase)",
            worktree.path,
            crate::worktree::human_bytes(*bytes)
        );
    }
    for error in &result.errors {
        crate::worktree_runtime::cache_diagnostics::record(task_id, Path::new(&worktree.path), "deletion", "deletion_failed", error);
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

/// Whole-worktree reclaim removes the regenerable build output along with everything else. Copy
/// the task's declared completion artifacts out of those directories first, so `work show` can
/// still point at them. A failed copy is logged, not blocking: reclaim has its own retention
/// rules, and holding a whole checkout for one artifact would pin its disk indefinitely.
fn preserve_declared_artifacts_before_reclaim(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
) {
    // Reading declarations is a store query; listing the build-output directories runs git.
    // Most tasks declare nothing, so skip the git work for them.
    let declared = crate::artifact_preservation::declared_artifacts_for_task(store, task_id);
    if declared.is_empty() {
        return;
    }
    let directories = crate::worktree::terminal_worktree_cache_directories(worktree);
    let outcome = crate::artifact_preservation::preserve_declared_artifacts(
        &crate::artifact_preservation::preserved_artifacts_root(),
        task_id,
        Path::new(&worktree.path),
        &directories,
        &declared,
        now_ms(),
    );
    crate::artifact_preservation::log_outcome(task_id, &outcome);
}

/// True when the directory named by the task's `worktree.path` belongs to a pool slot that has
/// not been handed to a task (any state but consumed, for example ready or filling). Pool slot names are
/// never reused, so a task row naming such a slot can only be left over from an earlier state;
/// either way the slot's files are not the task's to delete. When the pool rows cannot be read,
/// ownership is unknown, so this answers true and the directory is left alone.
fn worktree_path_held_by_live_pool_slot(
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
        let root = config.root.as_deref().filter(|root| *root != "auto").map(PathBuf::from).unwrap_or_else(crate::worktree::default_worktree_root);
        let Ok(candidate) = crate::disk_truth::recorded_cache_candidate(&root, &config.reclaim_nested_containers.iter().map(PathBuf::from).collect::<Vec<_>>(), &task.background_task_id, Path::new(&worktree.path)) else { continue };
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
        let still_due = store.get_task(&task_id).ok().flatten().is_some_and(|fresh| {
            fresh.worktree_version == task.worktree_version
                && fresh.started_at == task.started_at
                && terminal_worktree_cache_purge_due_in_store(store, &fresh, now, config)
        });
        if !still_due {
            continue;
        }
        if crate::disk_truth::revalidate_candidate_identity(&candidate).is_err() { continue; }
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
        let result = crate::worktree::purge_task_build_output(&worktree, &task_id, task.completed_at.unwrap_or(task.time_updated), &cache_directories, seedable);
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
    let Ok(mut value) = serde_json::from_str::<Value>(task.worktree_json.as_deref().unwrap_or("null")) else {
        return;
    };
    value["hydrationErrors"] = json!(worktree.hydration_errors);
    value["buildOutputRemoved"] = json!(worktree.build_output_removed);
    let removed_dependencies = result.deletions.iter()
        .filter_map(|(name, _)| crate::worktree::is_dependency_cache(name).then_some(name.as_str()))
        .collect::<HashSet<_>>();
    if !removed_dependencies.is_empty() {
        worktree.hydrated_paths.retain(|path| !removed_dependencies.contains(path.as_str()));
        value["hydratedPaths"] = json!(worktree.hydrated_paths);
        value["hydrationPending"] = json!(true);
    }
    let worktree_json = value.to_string();
    if !matches!(store.set_worktree(task_id, &worktree_json, claimed_version, now), Ok(WorktreeCasOutcome::Applied { .. })) {
        crate::worktree_runtime::cache_diagnostics::record(task_id, Path::new(&worktree.path), "record", "result_cas_lost", "could not persist cache removal result");
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: could not record the build output removed from {task_id}"
        );
    } else {
        prefrontal_core::write_ledger::credit(prefrontal_core::write_ledger::Domain::BuildOutputPurge, task_id, worktree_json.len() as u64, 0);
    }
}

pub fn disk_truth_task_lookup(
    store: &AlfonsoCoreStore,
    candidate: &crate::disk_truth::DiskTruthCandidate,
    now: i64,
    review_grace_ms: i64,
) -> crate::worktree_reclaim::TaskLookup {
    match store.is_task_paused(&candidate.task_id) {
        Ok(true) => return crate::worktree_reclaim::TaskLookup::RetainedForResume,
        Err(error) => return crate::worktree_reclaim::TaskLookup::LookupFailed(error.to_string()),
        Ok(false) => {}
    }
    let row = store.get_task(&candidate.task_id).map_err(|error| error.to_string());
    disk_truth_task_lookup_for_row(store, candidate, row.as_ref().map(Option::as_ref).map_err(Clone::clone), now, review_grace_ms)
}

/// `disk_truth_task_lookup` for a task row the caller has already read, after the caller has
/// itself refused a paused task or a failed pause lookup.
fn disk_truth_task_lookup_for_row(
    store: &AlfonsoCoreStore,
    candidate: &crate::disk_truth::DiskTruthCandidate,
    row: Result<Option<&ManagerTaskRecord>, String>,
    now: i64,
    review_grace_ms: i64,
) -> crate::worktree_reclaim::TaskLookup {
    let task = match row {
        Ok(Some(task)) => task,
        Ok(None) => return crate::worktree_reclaim::TaskLookup::Absent,
        Err(error) => return crate::worktree_reclaim::TaskLookup::LookupFailed(error),
    };
    if task.finalized_at.is_none() && store.is_closed_older_execution(&task.background_task_id) != Ok(false) {
        return crate::worktree_reclaim::TaskLookup::RetainedForResume;
    }
    let overflow_reclaim = crate::worktree_runtime::reclaim_proof::overflow_notice_due(store, task, now)
        && store.execution_has_closed_work_item(&task.background_task_id) == Ok(false)
        && parse_worktree(task).as_ref().is_some_and(crate::worktree::clean_reclaim::ready);
    if worktree_manual_recovery_required(task) && !overflow_reclaim {
        return crate::worktree_reclaim::TaskLookup::RetainedForManualRecovery;
    }
    if uncarried_files_retain_checkout(store, task) {
        return crate::worktree_reclaim::TaskLookup::RetainedForUncarriedFiles;
    }
    if unsettled_delivery_retains_checkout(store, task) { return crate::worktree_reclaim::TaskLookup::RetainedForResume; }
    match reclaim_pool_path_owners(store, candidate, now, review_grace_ms) {
        Ok(Some(_)) => {}
        Ok(None) => match store.worktree_path_has_other_owner(&candidate.task_id, &candidate.path.to_string_lossy()) {
            Ok(false) => {}
            Ok(true) => return crate::worktree_reclaim::TaskLookup::LookupFailed(
                "another task still owns this worktree path, so it stays until that task is done with it".into(),
            ),
            Err(error) => return crate::worktree_reclaim::TaskLookup::LookupFailed(error.to_string()),
        },
        Err(error) => return crate::worktree_reclaim::TaskLookup::LookupFailed(error),
    }
    let mut annotation = task_annotation_for_reclaim(task);
    let recycled_pool_pointer = match crate::worktree_reclaim::validate_disk_reclaim_pointer(
        candidate, annotation.worktree.as_ref(), || finalized_git_free_husk(store, task, &candidate.path),
    ) {
        Ok(recycled) => recycled,
        Err(error) => return crate::worktree_reclaim::TaskLookup::LookupFailed(error),
    };
    if !recycled_pool_pointer && interrupted_attempt_carried(store, task) {
        return crate::worktree_reclaim::TaskLookup::CarriedRetry(annotation);
    }
    if worktree_resume_retention_active(store, task, now, review_grace_ms) {
        return crate::worktree_reclaim::TaskLookup::RetainedForResume;
    }
    if recycled_pool_pointer {
        annotation.worktree = None;
        crate::worktree_reclaim::TaskLookup::FinalizedHusk(annotation)
    } else if overflow_reclaim { crate::worktree_reclaim::TaskLookup::NotifiedCleanOverflow(annotation) }
    else if crate::worktree_runtime::reclaim_proof::detached_running(task) { crate::worktree_reclaim::TaskLookup::DetachedCandidate(annotation) }
    else if finalized_git_free_husk(store, task, &candidate.path) { crate::worktree_reclaim::TaskLookup::FinalizedHusk(annotation) }
    else { crate::worktree_reclaim::TaskLookup::Present(annotation) }
}

fn reclaim_pool_path_owners(
    store: &AlfonsoCoreStore,
    candidate: &crate::disk_truth::DiskTruthCandidate,
    now: i64,
    review_grace_ms: i64,
) -> Result<Option<Vec<ManagerTaskRecord>>, String> {
    reclaim_pool_owner_records(store, &candidate.task_id, &candidate.path, now, review_grace_ms)
}

fn worktree_retained_for_task(store: &AlfonsoCoreStore, task: &ManagerTaskRecord, now: i64) -> bool {
    worktree_recovery_blocks_removal(store, task, now)
        || uncarried_files_retain_checkout(store, task)
        || unsettled_delivery_retains_checkout(store, task)
}

fn reclaim_pool_owner_records(
    store: &AlfonsoCoreStore,
    task_id: &str,
    path: &Path,
    now: i64,
    review_grace_ms: i64,
) -> Result<Option<Vec<ManagerTaskRecord>>, String> {
    if !path.file_name().and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix("pool-"))
        .is_some_and(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit())) {
        return Ok(None);
    }
    if matches!(path.try_exists(), Ok(false)) { return Ok(None); }
    let owners = store.worktree_reclaim_path_owners(path).map_err(|error| error.to_string())?;
    if !owners.first().is_some_and(|owner| owner.background_task_id == task_id)
        || owners.iter().any(|owner| {
            !task_is_terminal_for_worktree_reclaim(owner)
                || store.is_task_paused(&owner.background_task_id).unwrap_or(true)
                || worktree_retained_for_task(store, owner, now)
                || worktree_resume_retention_active(store, owner, now, review_grace_ms)
        }) {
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
                    return Self::failed(format!("pool path {} cannot be canonicalized: {error}", slot.path));
                }
            }
        }
        Self { canonical: Ok(canonical) }
    }

    fn failed(error: String) -> Self {
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: disk-truth pool lookup failed for this reclaim pass: {error}");
        Self { canonical: Err(error) }
    }

    pub fn lookup(&self, candidate: &crate::disk_truth::DiskTruthCandidate) -> crate::worktree_reclaim::PoolLookup {
        match &self.canonical {
            Ok(paths) if paths.contains(&candidate.path) => crate::worktree_reclaim::PoolLookup::PoolSlot,
            Ok(_) => crate::worktree_reclaim::PoolLookup::NotPool,
            Err(_) => crate::worktree_reclaim::PoolLookup::LookupFailed,
        }
    }
}

/// The admission the disk leg repeats inside a removal: the ordinary one, or the longer-window
/// one for a checkout whose Git registration is lost.
type DiskReclaimAdmit = fn(
    crate::disk_truth::DiskTruthCandidate,
    crate::worktree_reclaim::TaskLookup,
    crate::worktree_reclaim::PoolLookup,
    i64,
    i64,
    i64,
) -> Result<crate::worktree_reclaim::ReclaimAdmission, crate::worktree_reclaim::ReclaimRefusal>;

/// A disk candidate admitted for removal, with what the removal needs to repeat its checks.
struct DiskReclaimPrepared {
    candidate: crate::disk_truth::DiskTruthCandidate,
    identity_version: i64,
    bound: Option<crate::worktree::TaskWorktree>,
    admission: crate::worktree_reclaim::ReclaimAdmission,
    admit: DiskReclaimAdmit,
    missing_registration: bool,
    finalized_husk: bool,
    filesystem_only: bool,
    retry_attempt: crate::worktree_runtime::reclaim_retry::Attempt,
}

/// Decide whether one enumerated checkout is admitted for removal on this pass. Blocking: it
/// reads task and pool rows, inspects the checkout, may run `git worktree list`, and records retry
/// state. Returns None, after logging any refusal, when the checkout is not removed this pass.
#[allow(clippy::too_many_arguments)]
fn prefilter_disk_reclaim_candidate(
    store: &AlfonsoCoreStore,
    health_store_snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    registrations: &Mutex<crate::worktree_reclaim::RegistrationListings>,
    pool_snapshot: &PoolPathSnapshot,
    candidate: crate::disk_truth::DiskTruthCandidate,
    now: i64,
    timeout: i64,
    review_grace_ms: i64,
) -> Option<DiskReclaimPrepared> {
    // Surfacing a failure is not a terminal disposition. Keep retrying at a bounded
    // backoff; all the usual containment, age, identity, and liveness fences still apply.
    // A paused task, or one whose pause state cannot be read, keeps its checkout.
    if store.is_task_paused(&candidate.task_id).unwrap_or(true) {
        return None;
    }
    if crate::worktree_runtime::reclaim_retry::cooling_down(&candidate.path, crate::worktree_runtime::reclaim_retry::Leg::Disk, now) {
        return None;
    }
    if !worktree_preservation_retry_due(health_store_snapshot, &candidate.task_id, now) {
        return None;
    }
    // One read of the task row serves both the identity record and the admission lookup.
    let row = store.get_task(&candidate.task_id).map_err(|error| error.to_string());
    if let Ok(Some(task)) = &row {
        if crate::worktree_runtime::reclaim_proof::detached_running(task) && !worktree_reclaim_due(store, task, now, timeout, review_grace_ms) { return None; }
        crate::worktree_runtime::reclaim_proof::post_missing_overflow_notice(store, task, now);
    }
    let task_lookup = disk_truth_task_lookup_for_row(store, &candidate, row.as_ref().map(Option::as_ref).map_err(Clone::clone), now, review_grace_ms);
    let identity_task = row.ok().flatten();
    let identity_version = identity_task.as_ref().map_or(0, |task| task.worktree_version);
    let bound = identity_task.as_ref().and_then(parse_worktree);
    let _folder = $crate::worktree_runtime::janitor::project_io::enter(
        bound.as_ref().map_or(candidate.path.as_path(), |wt| Path::new(&wt.repo_root)),
    );
    if let crate::worktree_reclaim::TaskLookup::LookupFailed(error) = &task_lookup {
        log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "task_lookup", error, now);
        return None;
    }
    let pool_lookup = pool_snapshot.lookup(&candidate);
    if matches!(pool_lookup, crate::worktree_reclaim::PoolLookup::LookupFailed) {
        log_disk_truth_refusal(
            &candidate,
            Some(&candidate.task_id),
            "pool_lookup",
            "pool registration lookup failed or was inconclusive",
            now,
        );
        return None;
    }
    // Decide admission from the store and the disk witness before asking Git about the
    // checkout's registration. Both admissions refuse a live task, and both refuse a
    // directory too young for the ordinary window (the lost-registration window is never
    // shorter). When both refuse, the registration cannot change the outcome, so a live
    // or recently written directory costs no git process.
    let finalized_husk = matches!(task_lookup, crate::worktree_reclaim::TaskLookup::FinalizedHusk(_));
    let ordinary_admit: DiskReclaimAdmit = if finalized_husk { crate::worktree_reclaim::admit_finalized_husk } else { crate::worktree_reclaim::admit_candidate };
    let ordinary = ordinary_admit(
        candidate.clone(),
        task_lookup.clone(),
        pool_lookup,
        now,
        timeout,
        review_grace_ms,
    );
    let lost_registration = crate::worktree_reclaim::admit_missing_registration_candidate(
        candidate.clone(),
        task_lookup,
        pool_lookup,
        now,
        timeout,
        review_grace_ms,
    );
    let missing_registration = !finalized_husk && (ordinary.is_ok() || lost_registration.is_ok())
        && crate::worktree_reclaim::has_missing_worktree_registration_in(
            &candidate,
            &mut registrations.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
    let filesystem_only = finalized_husk || missing_registration || git_free_reclaim_candidate(&candidate.path, bound.as_ref());
    // The final revalidations in the removal repeat the admission that applies to this checkout.
    let admit: DiskReclaimAdmit = if missing_registration {
        crate::worktree_reclaim::admit_missing_registration_candidate
    } else {
        ordinary_admit
    };
    let admission = match if missing_registration { lost_registration } else { ordinary } {
        Ok(admission) => admission,
        // A task that still owns its checkout is not a failed removal attempt.
        Err(crate::worktree_reclaim::ReclaimRefusal::TaskIsLive) => return None,
        Err(refusal) => {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "admission",
                &format!("candidate refused: {refusal:?}"),
                now,
            );
            return None;
        }
    };
    let settled_ref = settled_merged_ref_for_task(store, &candidate.task_id);
    let retry_attempt = crate::worktree_runtime::reclaim_retry::Attempt::begin(
        &candidate.path, bound.as_ref().filter(|_| !finalized_husk), &candidate.task_id,
        crate::worktree_runtime::reclaim_retry::task_state(identity_task.as_ref(), settled_ref.as_deref()),
        settled_ref, now, crate::worktree_runtime::reclaim_retry::Leg::Disk,
    )?;
    Some(DiskReclaimPrepared {
        candidate,
        identity_version,
        bound,
        admission,
        admit,
        missing_registration, finalized_husk,
        filesystem_only,
        retry_attempt,
    })
}

/// Disk-leg removals that are queued or running, keyed by task id and checkout path.
fn queued_disk_removals() -> &'static Mutex<HashSet<(String, PathBuf)>> {
    static QUEUED: std::sync::OnceLock<Mutex<HashSet<(String, PathBuf)>>> = std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("worktree.queued_removals", &QUEUED)
}

/// A checkout's place in the disk-leg removal queue. Removals wait for one of the
/// `WORKTREE_REMOVAL_CONCURRENCY` slots, so on a backlog a removal queued by one pass can still
/// be waiting when the next pass runs; that pass must not queue a second removal of the same
/// checkout. Dropping the value, when its removal finishes or the pass skips the checkout,
/// frees the place.
struct QueuedDiskRemoval {
    key: (String, PathBuf),
}

impl QueuedDiskRemoval {
    /// None when a removal of this checkout is already queued or running.
    fn claim(candidate: &crate::disk_truth::DiskTruthCandidate) -> Option<Self> {
        let key = (candidate.task_id.clone(), candidate.path.clone());
        let inserted = queued_disk_removals()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key.clone());
        // Build the value only after the lock is released and only for a new entry: its Drop
        // takes the same lock and removes the entry.
        inserted.then(|| Self { key })
    }
}

impl Drop for QueuedDiskRemoval {
    fn drop(&mut self) {
        queued_disk_removals()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.key);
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

pub use crate::worktree_reclaim::git_free_reclaim_candidate;

fn persist_identity_reclaim_refusal(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    expected_worktree_version: i64,
    refusal: &crate::execution_binding::BindingRefusal,
    now: i64,
) {
    let reason = if refusal.code == "project_identity_unavailable" {
        "identity authority unavailable"
    } else {
        refusal.code
    };
    let message = format!("{reason}: {}", refusal.message);
    log_reclaim_stop_at(&worktree.path, reason, &format!(
        "[{PREFRONTAL_MODULE_ID}] WARN: reclaim deferred: path={} task_id={task_id} reason={message}", worktree.path
    ), now);
    if let Ok(Some(task)) = store.get_task(task_id) {
        if task.worktree_version == expected_worktree_version && !worktree_cleanup_completed(&task) && parse_worktree(&task).as_ref() == Some(worktree) {
            persist_worktree_cleanup_result(store, task_id, worktree, expected_worktree_version,
                Some(&message), Some(reason), worktree_cleanup_requires_validation(&task), now);
        }
    }
}

fn worktree_for_disk_candidate(
    candidate: &crate::disk_truth::DiskTruthCandidate,
    task: Option<&crate::worktree_reclaim::TaskAnnotation>,
) -> (
    Option<crate::worktree::TaskWorktree>,
    Option<String>,
    Option<String>,
) {
    let row_worktree = task.and_then(|task| task.worktree.as_ref());
    let durable = crate::worktree::discover_durable_worktree_metadata(&candidate.path).ok();
    let branch = row_worktree
        .map(|worktree| worktree.branch.clone())
        .filter(|branch| !branch.is_empty())
        .or_else(|| durable.as_ref().map(|metadata| metadata.branch.clone()));
    let repo_root = row_worktree
        .map(|worktree| worktree.repo_root.clone())
        .filter(|repo_root| !repo_root.is_empty())
        .or_else(|| durable.as_ref().map(|metadata| metadata.repo_root.clone()));
    let base_sha = row_worktree
        .map(|worktree| worktree.base_sha.clone())
        .filter(|base_sha| !base_sha.is_empty())
        .or_else(|| durable.as_ref().map(|metadata| metadata.head_sha.clone()))
        .unwrap_or_default();
    let worktree = match (branch.clone(), repo_root.clone()) {
        (Some(branch), Some(repo_root)) => Some(crate::worktree::TaskWorktree {
            hydrated_paths: row_worktree
                .map(|worktree| worktree.hydrated_paths.clone())
                .unwrap_or_default(),
            hydration_errors: row_worktree
                .map(|worktree| worktree.hydration_errors.clone())
                .unwrap_or_default(),
            project_id_hint: row_worktree.and_then(|worktree| worktree.project_id_hint.clone()),
            execution_binding: row_worktree.and_then(|worktree| worktree.execution_binding.clone()),
            checkout_sha: row_worktree.and_then(|worktree| worktree.checkout_sha.clone()),
            git_admin_id: row_worktree.and_then(|worktree| worktree.git_admin_id.clone()),
            ..crate::worktree::TaskWorktree::new(
                candidate.path.to_string_lossy().into_owned(),
                branch,
                base_sha,
                repo_root,
                false,
                false,
                Vec::new(),
            )
        }),
        _ => None,
    };
    (worktree, branch, repo_root)
}

/// How long a logged changeable reclaim refusal stays quiet. A refusal that persists is logged
/// again after this long, and remembered refusals older than this are forgotten, so the memory
/// holds only refusals seen within the last window.
pub const CHANGEABLE_REFUSAL_RELOG_AFTER_MS: i64 = 60 * 60 * 1000;

/// When each path/reason refusal pair was last logged.
#[derive(Default)]
pub struct ChangeableRefusalLog {
    pub logged_at: HashMap<String, i64>,
}
prefrontal_core::held_bytes!(entries(logged_at) ChangeableRefusalLog { logged_at });

impl ChangeableRefusalLog {
    /// Whether a refusal seen at `now` should be logged: the first time for its path and
    /// reason, and again once `CHANGEABLE_REFUSAL_RELOG_AFTER_MS` has passed since the last log.
    pub fn admit(&mut self, path: &Path, reason: &str, now: i64) -> bool {
        self.logged_at
            .retain(|_, logged| now.saturating_sub(*logged) < CHANGEABLE_REFUSAL_RELOG_AFTER_MS);
        let key = format!("{}|{}", path.display(), reason);
        if self.logged_at.contains_key(&key) {
            return false;
        }
        self.logged_at.insert(key, now);
        true
    }
}

/// Decide whether a retryable refusal should be logged now. The in-memory suppressor resets on
/// daemon restart, preserving one useful observation after a restart while preventing a busy
/// bridge, lease, or teardown from flooding every reclaim pass.
pub fn should_log_changeable_worktree_reclaim_refusal(path: &Path, reason: &str) -> bool {
    static LOGGED: std::sync::OnceLock<Mutex<ChangeableRefusalLog>> = std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("worktree.reclaim_refusal_log", &LOGGED)
        .lock()
        .expect("worktree reclaim refusal log state poisoned")
        .admit(path, reason, now_ms())
}

/// Emit one line when a retryable reclaim refusal first appears, then stay quiet for that
/// path/reason pair for `CHANGEABLE_REFUSAL_RELOG_AFTER_MS`.
fn log_changeable_worktree_reclaim_refusal(path: &Path, task_id: Option<&str>, reason: &str) {
    if should_log_changeable_worktree_reclaim_refusal(path, reason) {
        #[cfg(any(test, feature = "test-support"))]
        WORKTREE_RECLAIM_DEFERRED_LOGS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(format!("path={} reason={reason}", path.display()));
        match task_id {
            Some(task_id) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: reclaim deferred: path={} task_id={} reason={reason}",
                path.display(),
                task_id,
            ),
            None => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: reclaim deferred: path={} reason={reason}",
                path.display(),
            ),
        }
    }
}

/// Resolve the directory the reclaim sweep walks and enumerate it.
///
/// An operator-configured root is always walked, so a missing one surfaces as a
/// `root_canonicalization` diagnostic: it names a directory that should exist. The default root
/// is different. It is only created by the first worktree task, so on a host that has never run
/// one, nothing exists at that path and there is nothing to reclaim; the sweep returns an empty
/// report instead of a diagnostic that would be logged as a deferred reclaim on every start.
/// A configured root that names the default path counts as the default root: config loading
/// rewrites `root: "auto"` to that path, and it is still only created by the first worktree task.
/// Any other failure on the default root (a permission error, a non-directory entry, a dangling
/// symlink) still goes through the enumeration and is reported.
pub fn enumerate_reclaim_sweep(
    configured_root: Option<&str>,
    default_root: PathBuf,
    nested: &[PathBuf],
    now: i64,
) -> crate::disk_truth::EnumerationReport {
    let root = match configured_root {
        Some(root) if root != "auto" => PathBuf::from(root),
        _ => default_root.clone(),
    };
    if root == default_root {
        if let Err(error) = std::fs::symlink_metadata(&root) {
            if error.kind() == std::io::ErrorKind::NotFound {
                return crate::disk_truth::EnumerationReport::default();
            }
        }
    }
    crate::disk_truth::enumerate_candidates_filtered(std::slice::from_ref(&root), nested, |path| {
        // This backoff already blocks reclaim below. Apply it before reading the directory's
        // contents as well; once it expires, enumeration and deletion still revalidate everything.
        !crate::worktree_runtime::reclaim_retry::cooling_down(
            path, crate::worktree_runtime::reclaim_retry::Leg::Disk, now,
        )
    })
}

// Adopted pool checkouts keep pool-N names, so disk enumeration cannot infer their
// task ids. recorded_cache_candidate checks configured-root containment and captures directory
// identity and mtimes; disk reclaim still checks age, task/pool ownership, liveness and preservation.
fn append_terminal_pool_reclaim_candidates(
    store: &AlfonsoCoreStore,
    root: &Path,
    nested: &[PathBuf],
    now: i64,
    report: &mut crate::disk_truth::EnumerationReport,
) {
    let ids = match store.terminal_pool_worktree_cache_task_ids() {
        Ok(ids) => ids,
        Err(error) => {
            report.diagnostics.push(crate::disk_truth::DiskTruthDiagnostic {
                path: root.to_path_buf(), task_id: None,
                check: "pool_task_lookup".into(), error: error.to_string(),
            });
            return;
        }
    };
    for id in ids {
        let Ok(Some(task)) = store.get_task(&id) else { continue };
        let Some(worktree) = parse_worktree(&task) else { continue };
        let path = Path::new(&worktree.path);
        let _folder = $crate::worktree_runtime::janitor::project_io::enter(path);
        if crate::worktree_runtime::reclaim_retry::cooling_down(
            path, crate::worktree_runtime::reclaim_retry::Leg::Disk, now,
        ) { continue; }
        match crate::disk_truth::recorded_cache_candidate(root, nested, &id, path) {
            Ok(candidate) => {
                if !store.worktree_reclaim_path_owners(&candidate.path).ok()
                    .and_then(|owners| owners.into_iter().next())
                    .is_some_and(|owner| owner.background_task_id == id) { continue; }
                if !report.candidates.iter().any(|existing| existing.path == candidate.path) {
                    report.candidates.push(candidate);
                }
            }
            Err(error) => {
                if !matches!(path.try_exists(), Ok(false)) {
                    report.diagnostics.push(crate::disk_truth::DiskTruthDiagnostic {
                        path: path.to_path_buf(), task_id: Some(id),
                        check: "pool_task_path".into(), error,
                    });
                }
            }
        }
    }
}

/// Log each enumeration diagnostic as a deferred reclaim for its path.
pub fn log_reclaim_sweep_diagnostics(diagnostics: Vec<crate::disk_truth::DiskTruthDiagnostic>, now: i64) {
    for diagnostic in diagnostics {
        let identity = crate::disk_truth::FileIdentity {
            device: 0,
            inode: 0,
        };
        let path = diagnostic.path.clone();
        let candidate = crate::disk_truth::DiskTruthCandidate {
            canonical_root: path.parent().unwrap_or(&path).to_path_buf(),
            path,
            task_id: diagnostic.task_id.clone().unwrap_or_default(),
            identity,
            newest_mtime_ms: now,
            entries: Default::default(),
            pool: crate::disk_truth::PoolClassification::Unchecked,
        };
        log_disk_truth_refusal(
            &candidate,
            diagnostic.task_id.as_deref(),
            &diagnostic.check,
            &diagnostic.error,
            now,
        );
    }
}

fn log_disk_truth_refusal(
    candidate: &crate::disk_truth::DiskTruthCandidate,
    task_id: Option<&str>,
    check: &str,
    error: &str,
    _now_ms: i64,
) {
    let reason = format!("check={check} error={error}");
    log_changeable_worktree_reclaim_refusal(&candidate.path, task_id, &reason);
}

/// Record that this persisted worktree-reclaim row has been settled, so later reclaim passes
/// exclude it from admission.
fn log_worktree_reclaim_settled(
    worktree: &crate::worktree::TaskWorktree,
    task_id: &str,
    reason: &str,
) {
    let message = format!(
        "reclaim settled: path={} task_id={} reason={reason}",
        worktree.path, task_id
    );
    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: {message}");
    #[cfg(any(test, feature = "test-support"))]
    WORKTREE_RECLAIM_SETTLEMENT_LOGS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(message);
}

/// Stamp a stable disk-truth refusal only after the store version validates the row we inspected.
/// If the conditional write is lost or the store is unavailable, the row's state may differ from
/// the inspected state, so leave it eligible and log the retryable refusal once instead of settling it.
fn settle_stable_worktree_reclaim_refusal(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    worktree: &crate::worktree::TaskWorktree,
    reason: &'static str,
    now: i64,
) {
    maybe_interfere_worktree_cas(store, &task.background_task_id);
    match store.mark_worktree_reclaimed(&task.background_task_id, task.worktree_version, now) {
        Ok(WorktreeCasOutcome::Applied { .. }) => {
            log_worktree_reclaim_settled(worktree, &task.background_task_id, reason);
        }
        Ok(WorktreeCasOutcome::Lost { current }) => {
            log_changeable_worktree_reclaim_refusal(
                Path::new(&worktree.path),
                Some(&task.background_task_id),
                &format!("reclaim_settlement_cas_lost: current_version={current}"),
            );
        }
        Err(error) => {
            log_changeable_worktree_reclaim_refusal(
                Path::new(&worktree.path),
                Some(&task.background_task_id),
                &format!("reclaim_settlement_write_failed: {error}"),
            );
        }
    }
}





/// Serializes every git/filesystem mutation of one pool slot. The database version check protects
/// against another process or a restart; this in-memory lock prevents the filler and cleanup pass
/// from both inspecting a slot and then mutating it at the same time in this process.
pub struct PoolSlotOpGuard {
    set: Arc<Mutex<HashSet<i64>>>,
    pool_id: i64,
}

impl Drop for PoolSlotOpGuard {
    fn drop(&mut self) {
        self.set
            .lock()
            .expect("pool slot guards poisoned")
            .remove(&self.pool_id);
    }
}

/// In-memory owner for a pool row whose path is being transferred to a task. Restarting the module
/// drops every such owner, so the persisted row becomes eligible for the single recovery routine
/// that inspects git reality and either adopts, restores, or quarantines the path.
pub struct PoolAcquireClaim {
    claims: Arc<Mutex<HashSet<i64>>>,
    pool_id: i64,
}

impl Drop for PoolAcquireClaim {
    fn drop(&mut self) {
        self.claims
            .lock()
            .expect("pool acquire claims poisoned")
            .remove(&self.pool_id);
    }
}




/// The merged ref a work settlement recorded for this execution, when the task is the
/// execution its work item settled.
fn settled_merged_ref_for_task(store: &AlfonsoCoreStore, task_id: &str) -> Option<String> {
    let item_id = store.work_item_for_execution(task_id).ok().flatten()?;
    let context = store.settlement_context(&item_id).ok()?;
    if context.execution_task_id.as_deref() != Some(task_id) {
        return None;
    }
    context
        .existing_merged_ref
        .filter(|reference| !reference.trim().is_empty())
}

/// What a finalized task's outcome says about uncommitted leftovers in its worktree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeftoverDecision {
    /// The head accepted (settled) or discarded the delivery, so the leftovers are not
    /// wanted: save them as a patch and reclaim.
    Release(&'static str),
    /// The task errored, was cancelled or interrupted, was rejected, or has no settlement
    /// record: keep the worktree and tell the parent how to release it. `settled` is true when
    /// the head already recorded a settlement for the delivery (for example the task errored on
    /// a follow-up after its delivery was accepted); such a worktree must never be released by
    /// discard, because a discard would replace the recorded settlement and its quality score.
    Keep {
        decision: &'static str,
        settled: bool,
    },
}

fn terminal_leftover_decision(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
) -> LeftoverDecision {
    let outcome = ManagerTaskStore::get_evaluation(store, &task.background_task_id)
        .ok()
        .flatten()
        .map(|evaluation| evaluation.outcome);
    if outcome.as_deref() == Some("discarded") {
        return LeftoverDecision::Release("discarded");
    }
    let settled = outcome.as_deref() == Some("finalized");
    let keep = |decision| LeftoverDecision::Keep { decision, settled };
    let state = task
        .task_state
        .as_deref()
        .unwrap_or(task.status_snapshot.as_str());
    match state {
        "error" => return keep("error"),
        "cancelled" => return keep("cancelled"),
        "interrupt" => return keep("interrupted"),
        _ => {}
    }
    match outcome.as_deref() {
        Some("finalized") => LeftoverDecision::Release("settled"),
        Some("rejected") => keep("rejected"),
        Some("cancelled") => keep("cancelled"),
        _ => keep("no settlement record"),
    }
}



/// What the reclaim worker found when it kept a worktree for its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeptLeftovers {
    decision: &'static str,
    settled: bool,
    paths: Vec<String>,
    /// The checkout is kept because its changes don't fit in the patch that would replace it.
    beyond_patch: bool,
}

/// The refusal recorded for a kept worktree. For an unsettled task it names the head action that
/// releases it. For a settled task it never suggests discard (that would overwrite the recorded
/// settlement); it says how to keep the leftover files instead.
fn kept_worktree_refusal(
    task_id: &str,
    decision: &str,
    settled: bool,
    branch: &str,
    paths: &[String],
) -> String {
    if settled {
        return format!(
            "uncommitted_changes_kept: the delivery of task {task_id} is settled, but its worktree (task outcome: {decision}) still holds uncommitted output that is not core-hydrated content: {}. It is kept so that output is not lost. {}",
            listed_leftover_paths(paths),
            settled_leftover_instructions(branch)
        );
    }
    format!(
        "uncommitted_changes_kept: the task worktree holds uncommitted changes and the task outcome ({decision}) does not release them, so it is kept for its owner. Release it with work(action=\"discard\", id=\"{task_id}\"); the changes are saved as a patch first."
    )
}

/// How the head keeps a settled task's leftover output. Reclaim retries on its normal cadence
/// and removes the worktree only once nothing uncommitted remains, so the head acts first.
fn settled_leftover_instructions(branch: &str) -> String {
    format!(
        "To keep these files, either commit them on the task branch {branch} and integrate that commit, or copy them out of the worktree and then delete them there. Once no uncommitted output remains, the next reclaim pass removes the worktree; the recorded settlement stays as it is."
    )
}

/// The leftover paths for a refusal or wake: at most 20 named, then a count of the rest.
fn listed_leftover_paths(paths: &[String]) -> String {
    const LISTED_PATHS: usize = 20;
    let mut files = paths
        .iter()
        .take(LISTED_PATHS)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if paths.len() > LISTED_PATHS {
        files.push_str(&format!(" and {} more", paths.len() - LISTED_PATHS));
    }
    if files.is_empty() {
        files = "(could not list them)".to_string();
    }
    files
}



fn log_removed_checkout_files(task_id: &str, paths: &[String]) {
    if paths.is_empty() { return; }
    let mut directories = std::collections::BTreeMap::<String, usize>::new();
    for path in paths {
        let directory = Path::new(path).parent().filter(|parent| !parent.as_os_str().is_empty())
            .map(|parent| format!("{}/", parent.display())).unwrap_or_else(|| "(checkout root)".into());
        *directories.entry(directory).or_default() += 1;
    }
    let groups = directories.into_iter().map(|(directory, count)| format!("{directory} ({count} paths)")).collect::<Vec<_>>();
    let line = format!("[{PREFRONTAL_MODULE_ID}] INFO: removing uncommitted files of released task {task_id}: {}", listed_leftover_paths(&groups));
    eprintln!("{line}");
    #[cfg(any(test, feature = "test-support"))]
    WORKTREE_REMOVED_CHECKOUT_FILES_LOGS.lock().unwrap().push(line);
}

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_REMOVED_CHECKOUT_FILES_LOGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn save_leftovers_patch_for_task(
    task: Option<&ManagerTaskRecord>,
    task_id: &str,
    wt: &crate::worktree::TaskWorktree,
) -> Result<PathBuf, String> {
    crate::worktree::save_worktree_leftovers_patch(wt, &leftovers_output_dir(task, wt), task_id)
}

/// Before an explicit discard, cancel, or release removes a worktree, save any authored
/// uncommitted changes as a patch. The head already chose removal, so a failed save is logged
/// and the removal goes ahead.
fn preserve_discarded_leftovers(
    store: &AlfonsoCoreStore,
    task_id: &str,
    wt: &crate::worktree::TaskWorktree,
) {
    let Ok(_git) = crate::worktree::task_git_scope(wt, task_id) else { return };
    if !Path::new(&wt.path).is_dir()
        || !matches!(
            crate::worktree::classify_reclaim_dirty_status(&wt.path, &wt.repo_root),
            Ok(crate::worktree::WorktreeDirtyClassification::Authored)
        )
    {
        return;
    }
    let task = store.get_task(task_id).ok().flatten();
    match save_leftovers_patch_for_task(task.as_ref(), task_id, wt) {
        Ok(patch) => eprintln!(
            "[{PREFRONTAL_MODULE_ID}] INFO: discarding worktree {} of task {task_id}: uncommitted leftovers saved to {} before removal",
            wt.path,
            patch.display()
        ),
        Err(error) => eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: discarding worktree {} of task {task_id}: could not save its uncommitted leftovers first: {error}",
            wt.path
        ),
    }
}

/// Save eligible changes and keep the task branch tip in `refs/alfonso/reclaimed/<task>` before removal.
/// On failure, name the uncommitted files and leave the checkout in place.
fn preserve_cancelled_checkout_before_removal(
    task_id: &str,
    wt: &crate::worktree::TaskWorktree,
    release_untracked: bool,
) -> Result<(), String> {
    let path = Path::new(&wt.path);
    if !path.is_dir() {
        return Ok(());
    }
    // A directory with no `.git` entry has no checkout state to commit; husk cleanup owns it.
    if matches!(
        std::fs::symlink_metadata(path.join(".git")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    ) {
        return Ok(());
    }
    let _git = crate::worktree::task_git_scope(wt, task_id)?;
    let refusal = |error: String| {
        let paths = crate::worktree::authored_reclaim_leftovers(&wt.path, &wt.repo_root)
            .map(|leftovers| leftovers.into_iter().map(|entry| entry.path).collect::<Vec<_>>())
            .unwrap_or_default();
        format!(
            "cancel_preservation_failed: {error} Uncommitted files: {}.",
            listed_leftover_paths(&paths)
        )
    };
    match crate::worktree::classify_reclaim_dirty_status(&wt.path, &wt.repo_root) {
        Ok(crate::worktree::WorktreeDirtyClassification::Authored) => {}
        Ok(_) => return Ok(()),
        Err(error) => {
            return Err(refusal(format!(
                "could not inspect the task checkout before removal: {error}."
            )))
        }
    }
    if release_untracked {
        return match crate::worktree::commit_released_worktree_changes(&wt.path, task_id, &wt.base_sha) {
            crate::worktree::WipCommitOutcome::Failed(error) => Err(refusal(format!(
                "could not commit the uncommitted work onto the task branch: {error}."
            ))),
            crate::worktree::WipCommitOutcome::SkippedUntracked(_) => Err(refusal(
                "untracked files appeared while checking the checkout for removal.".into(),
            )),
            crate::worktree::WipCommitOutcome::Clean | crate::worktree::WipCommitOutcome::Committed(_) => Ok(()),
        };
    }
    let control = crate::worktree::RetryPreservationControl::new();
    match crate::worktree::preserve_cancelled_worktree(wt, task_id, &control) {
        Ok(preserved) => {
            if preserved.tip != preserved.previous_tip {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] INFO: preserved uncommitted work of task {task_id} as commit {} on branch {} before removing {}",
                    preserved.tip, wt.branch, wt.path
                );
            }
            Ok(())
        }
        Err(error) => Err(refusal(format!(
            "could not commit the uncommitted work onto the task branch: {error}."
        ))),
    }
}

/// Before a finalized task's checkout is removed while it still holds work the parent never
/// received (task commits that are not integrated, or uncommitted output), keep that work in Git.
/// The owner has already settled the task, so retaining the directory protects nothing a ref
/// cannot. When `dirty`, a readable patch is saved beside the task output (best effort) and the
/// uncommitted output is committed onto the task branch; the caller then records the branch tip
/// in `refs/alfonso/reclaimed/<task>` before deleting the branch. An error means the checkout
/// could not be inspected or its output could not be committed; the caller must keep the checkout.
fn preserve_finalized_checkout_before_removal(
    store: &AlfonsoCoreStore,
    run: &ScheduledWorktreeRemoval,
    task: Option<&ManagerTaskRecord>,
    decision: &str,
    dirty: bool,
    release_untracked: bool,
) -> Result<(), String> {
    let ScheduledWorktreeRemoval { task_id, wt, delete_branch, .. } = run;
    if dirty {
        match save_leftovers_patch_for_task(task, task_id, wt) {
            Ok(patch) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] INFO: reclaiming worktree {} of {decision} task {task_id}: uncommitted output saved to {} and committed to branch {} before removal",
                wt.path,
                patch.display(),
                wt.branch
            ),
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: reclaiming worktree {} of {decision} task {task_id}: could not save a patch of its uncommitted output first: {error}",
                wt.path
            ),
        }
    }
    if *delete_branch && task.is_some_and(|task| crate::worktree_runtime::service_items::execution_is_settled_for_reclaim(store, task)) {
        crate::worktree::preserve_settled_checkout_before_removal(wt, task_id)
            .map_err(|error| format!("finalized_preservation_failed: {error}"))
    } else {
        preserve_cancelled_checkout_before_removal(task_id, wt, release_untracked).map_err(|error| {
            error.replacen("cancel_preservation_failed", "finalized_preservation_failed", 1)
        })
    }
}

fn is_missing_worktree_git_failure(code: &str, error: &str) -> bool {
    let lower = error.to_ascii_lowercase();
    lower.contains("not a working tree")
        || (matches!(code, "worktree_uninspectable" | "worktree_cleanup")
            && lower.contains("not a git repository"))
}

/// A terminal row may cross the husk boundary only after the cleanup git operation has reported
/// missing worktree metadata. The task-id/path match and the absent `.git` entry make this a
/// hollow-directory verdict rather than a generic filesystem fallback.
fn reclaim_husk_after_git_failure(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    delete_branch: bool,
    expected_worktree_version: &mut i64,
    code: &str,
    error: &str,
) -> Option<crate::worktree::WorktreeRemovalResult> {
    if !is_missing_worktree_git_failure(code, error) {
        return None;
    }
    let task = store.get_task(task_id).ok().flatten()?;
    if !task_is_terminal_for_worktree_reclaim(&task)
        || !crate::worktree::is_husk_worktree(&worktree.path, task_id)
    {
        return None;
    }
    // A husk can still have a branch in its parent repository. Losing the checkout
    // metadata must not bypass the durable tip fence used by ordinary removal.
    let kept_tip = if delete_branch { preserve_task_tip_before_branch_deletion(
        store, task_id, worktree, expected_worktree_version, false, now_ms(),
    ).map_err(|error| eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: husk branch retained: {error}")).ok().flatten() } else { None };
    Some(crate::worktree::reclaim_husk_worktree_after_teardown(
        worktree,
        task_id,
        kept_tip.as_deref(),
    ))
}



pub const PRESERVATION_FAILURE_SURFACE_RETRIES: usize = 3;
pub const WORKTREE_SKIPPED_UNTRACKED: &str = "worktree_skipped_untracked";

/// Consecutive preservation failures after which core records one finished task's
/// preservation as exhausted and stops retrying it. Three failures surface degraded
/// health so the failure is noticed; the attempts after that climb the retry backoff
/// ladder (up to an hour between passes), which is every documented repair avenue:
/// refusals the owner must clear already notify the owner instead of degrading
/// health, a restored task branch recovers on the next pass, and identity outages
/// heal on their own. A checkout still failing after ten consecutive attempts,
/// across roughly half a working day of passes, is not transient: keeping it in the
/// degraded set would hold core's health signal down forever for one dead checkout.
/// The exhausted record stays visible in work show and diagnostics findings, and
/// discarding the task still removes its worktree.
pub const PRESERVATION_FAILURE_TERMINAL_RETRIES: usize = 10;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreePreservationFailureRow {
    pub task_id: String,
    pub path: String,
    pub retry_count: usize,
    pub last_error: String,
    pub error_code: Option<&'static str>,
    pub next_retry_at: i64,
    pub owner_wait_witness: Option<PathBuf>,
    /// Set once retry_count reaches the terminal bound: the task's preservation is
    /// recorded exhausted. Terminal rows are never retried and never degrade health;
    /// they are the visible record, not a live failure.
    pub terminal: bool,
    /// When the row terminalized (or the durable record's time when the row was
    /// rebuilt from it). Diagnostics findings keeps only rows inside its window.
    pub terminal_at: i64,
}

impl WorktreePreservationFailureRow {
    fn affects_core_health(&self) -> bool {
        !self.terminal
            && self.retry_count >= PRESERVATION_FAILURE_SURFACE_RETRIES
            && !matches!(self.error_code, Some("worktree_head_mismatch" | WORKTREE_SKIPPED_UNTRACKED))
    }
}

pub fn worktree_preservation_retry_due(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    task_id: &str,
    now: i64,
) -> bool {
    snapshot.lock().expect("health snapshot poisoned")
        .worktree_preservation_failures
        .iter()
        .find(|row| row.task_id == task_id)
        .is_none_or(|row| !row.terminal && row.owner_wait_witness.is_none() && now >= row.next_retry_at)
}

fn worktree_preservation_waits_for_owner(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    task_id: &str,
) -> bool {
    snapshot.lock().expect("health snapshot poisoned")
        .worktree_preservation_failures.iter()
        .any(|row| row.task_id == task_id && row.owner_wait_witness.is_some())
}

fn note_worktree_preservation_owner_wait(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    candidate: &crate::disk_truth::DiskTruthCandidate,
    paths: crate::worktree::SkippedUntrackedReclaimPaths,
) -> String {
    let path = candidate.path.to_string_lossy().into_owned();
    let task_id = &candidate.task_id;
    let crate::worktree::SkippedUntrackedReclaimPaths { witness, total, sample } = paths;
    let detail = format!("{WORKTREE_SKIPPED_UNTRACKED}: {total} excluded untracked paths remain in {path}: {sample:?}");
    let mut snapshot = snapshot.lock().expect("health snapshot poisoned");
    snapshot.worktree_preservation_failures.retain(|row| &row.task_id != task_id);
    snapshot.worktree_preservation_failures.push(WorktreePreservationFailureRow {
        task_id: task_id.clone(),
        path: path.clone(),
        retry_count: 1,
        last_error: detail.clone(),
        error_code: Some(WORKTREE_SKIPPED_UNTRACKED),
        next_retry_at: i64::MAX,
        owner_wait_witness: Some(witness),
        terminal: false,
        terminal_at: 0,
    });
    let listed = sample
        .iter()
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let more = total.saturating_sub(sample.len());
    let more = if more > 0 { format!(", and {more} more") } else { String::new() };
    snapshot.worktree_skipped_untracked_notices.insert(task_id.clone(), format!(
        "Background task {task_id} finished, but its checkout at {path} still holds {total} untracked files that its branch doesn't have: {listed}{more}. The repository doesn't ignore them, so prefrontal keeps the checkout rather than delete them. Delete those files, or discard the task, which removes the checkout with them. Ignoring that folder in the repository's .gitignore stops this for later workers."
    ));
    detail
}

pub fn preservation_retry_backoff_ms(retry_count: usize) -> i64 {
    // The first surfaced failure gets another try on the next cadence. Persistent failures
    // back off exponentially to an hour, but never exhaust their right to retry.
    let exponent = retry_count.saturating_sub(PRESERVATION_FAILURE_SURFACE_RETRIES).min(3);
    (WORKTREE_RECLAIM_INTERVAL_MS * (1_i64 << exponent)).min(60 * 60_000)
}

fn note_worktree_preservation_failure(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    candidate: &crate::disk_truth::DiskTruthCandidate,
    error: String,
    error_code: Option<&'static str>,
    now: i64,
) -> bool {
    // True when this failure terminalized the row: the caller records the durable
    // marker and notifies the owner once. A branch that moved under its checkout
    // is the owning head's to restore, with its own once-only notice and no health
    // impact, so it never terminalizes.
    let terminalizable = error_code != Some("worktree_head_mismatch");
    let mut snapshot = snapshot.lock().expect("health snapshot poisoned");
    if let Some(row) = snapshot
        .worktree_preservation_failures
        .iter_mut()
        .find(|row| row.task_id == candidate.task_id)
    {
        if row.terminal {
            return false;
        }
        row.path = candidate.path.to_string_lossy().into_owned();
        row.retry_count = row.retry_count.saturating_add(1);
        row.last_error = error;
        row.error_code = error_code;
        row.next_retry_at = now.saturating_add(preservation_retry_backoff_ms(row.retry_count));
        if terminalizable && row.retry_count >= PRESERVATION_FAILURE_TERMINAL_RETRIES {
            row.terminal = true;
            row.terminal_at = now;
            row.next_retry_at = i64::MAX;
            return true;
        }
        false
    } else {
        let terminal =
            terminalizable && 1 >= PRESERVATION_FAILURE_TERMINAL_RETRIES;
        snapshot
            .worktree_preservation_failures
            .push(WorktreePreservationFailureRow {
                task_id: candidate.task_id.clone(),
                path: candidate.path.to_string_lossy().into_owned(),
                retry_count: 1,
                last_error: error,
                error_code,
                next_retry_at: now.saturating_add(preservation_retry_backoff_ms(1)),
                owner_wait_witness: None,
                terminal,
                terminal_at: if terminal { now } else { 0 },
            });
        terminal
    }
}

fn clear_worktree_preservation_failure(snapshot: &Arc<Mutex<HealthStoreSnapshot>>, task_id: &str) {
    snapshot
        .lock()
        .expect("health snapshot poisoned")
        .worktree_preservation_failures
        .retain(|row| row.task_id != task_id);
}

/// The durable record of an exhausted preservation, kept in the task's worktree
/// metadata. work show parses that metadata into its worktree section, so the
/// record (and the exact remaining paths in its error) stays visible after
/// restarts; a later pass rebuilds the terminal row from it instead of retrying
/// the checkout from zero.
fn preservation_exhausted_marker(task: &ManagerTaskRecord) -> Option<Value> {
    serde_json::from_str::<Value>(task.worktree_json.as_deref().unwrap_or("null"))
        .ok()?
        .get("cleanup")
        .filter(|cleanup| {
            cleanup.get("status").and_then(Value::as_str) == Some("failed")
                && cleanup.get("reason").and_then(Value::as_str)
                    == Some("preservation_exhausted")
        })
        .cloned()
}

/// Write the exhausted-preservation record onto the task row: the work show
/// cleanup slot already renders status/reason/lastError in both show surfaces,
/// so the record needs no new view. Best effort under compare-and-swap: a lost
/// write means another writer moved the row, and the in-memory terminal row
/// still stops retries for this process while the next pass re-ensures the
/// marker from that row.
fn record_preservation_exhausted(
    store: &AlfonsoCoreStore,
    task_id: &str,
    error: &str,
    now: i64,
) {
    let Ok(Some(task)) = store.get_task(task_id) else {
        return;
    };
    if preservation_exhausted_marker(&task).is_some() {
        return;
    }
    let mut value: Value =
        serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
            .unwrap_or(Value::Null);
    let Some(object) = value.as_object_mut() else {
        return;
    };
    object.insert(
        "cleanup".to_string(),
        json!({
            "status": "failed",
            "reason": "preservation_exhausted",
            "attempts": PRESERVATION_FAILURE_TERMINAL_RETRIES,
            "lastError": error,
            "failedAt": now,
        }),
    );
    let _ = store.set_worktree(task_id, &value.to_string(), task.worktree_version, now);
}

/// The terminal row for a task, if one is recorded.
fn terminal_preservation_row(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    task_id: &str,
) -> Option<WorktreePreservationFailureRow> {
    snapshot
        .lock()
        .expect("health snapshot poisoned")
        .worktree_preservation_failures
        .iter()
        .find(|row| row.task_id == task_id && row.terminal)
        .cloned()
}

/// Recreate the terminal row from the durable record, for example after a
/// restart dropped the in-memory rows. Never runs preservation: the row only
/// carries the record into health metrics and diagnostics findings.
fn ensure_terminal_preservation_row(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    candidate: &crate::disk_truth::DiskTruthCandidate,
    marker: &Value,
    now: i64,
) {
    let mut snapshot = snapshot.lock().expect("health snapshot poisoned");
    if snapshot
        .worktree_preservation_failures
        .iter()
        .any(|row| row.task_id == candidate.task_id)
    {
        return;
    }
    snapshot
        .worktree_preservation_failures
        .push(WorktreePreservationFailureRow {
            task_id: candidate.task_id.clone(),
            path: candidate.path.to_string_lossy().into_owned(),
            retry_count: PRESERVATION_FAILURE_TERMINAL_RETRIES,
            last_error: marker
                .get("lastError")
                .and_then(Value::as_str)
                .unwrap_or("worktree preservation recorded exhausted")
                .to_string(),
            error_code: None,
            next_retry_at: i64::MAX,
            owner_wait_witness: None,
            terminal: true,
            terminal_at: marker.get("failedAt").and_then(Value::as_i64).unwrap_or(now),
        });
}

/// Prepend the interpolated worktree-context block to the FIRST text part of an opaque initial-prompt
/// body. The plugin owns the WORDS (a `{worktree_path}/{branch}/{base_sha}/{repo_root}` template: the
/// Alfonso-specific "you are in an isolated worktree; commit on this branch, report commit_sha"
/// guidance); the MODULE owns the VALUES (it just created the worktree). This is the one structured,
/// module-owned metadata splice into the otherwise-opaque body (the harness boundary): the module
/// substitutes the placeholders and prepends `<block>\n\n` ahead of the worker's prompt text, so the
/// mason's first turn sees its worktree path/branch. Returns the body unchanged if it is not a JSON
/// object, has no text part, or no template is provided (a non-mason launch carries neither).
/// Prefix of the preparation fact that reports a preparation run; its remainder is the
/// `prepared:` line of the worktree context.
const PREPARED_PREFIX: &str = "Worktree prepared: ";
/// The preparation fact for a worktree where no prerequisite command ran.
const NOTHING_PREPARED: &str = "no prerequisite commands (skipped)";

/// Core's worktree context for a worker's first message: facts only, built from the task's
/// own worktree record. The first line of a successful preparation fact becomes the
/// `prepared:` line, left out when no command ran; any other preparation text (a build
/// failure, restored files, hydration or carry notices) follows the block unchanged.
/// A launching host's own context template, which older bundles still send, is ignored.
pub fn worktree_context_block(
    wt: &crate::worktree::TaskWorktree,
    preparation_fact: &str,
) -> String {
    let mut block = format!(
        "<worktree_context>\nworktree_path: {}\nbranch: {}\nbase_sha: {}\nparent_repo_root: {}\n",
        wt.path, wt.branch, wt.base_sha, wt.repo_root
    );
    let mut rest = preparation_fact;
    if let Some(prepared) = preparation_fact.strip_prefix(PREPARED_PREFIX) {
        let (line, after) = prepared.split_once('\n').unwrap_or((prepared, ""));
        if line != NOTHING_PREPARED {
            block.push_str(&format!("prepared: {line}\n"));
        }
        rest = after;
    }
    block.push_str("</worktree_context>");
    let rest = rest.trim();
    if !rest.is_empty() {
        block.push_str("\n\n");
        block.push_str(rest);
    }
    block
}

/// Prepend `block` to the first text part of a prompt body. The body shape is the
/// launch prompt body ({agent, model?, system?, tools?, parts:[{type:"text", text}]});
/// the worker's own prompt text stays intact after the block.
pub fn prepend_to_first_text(body: &str, block: &str) -> String {
    let Ok(mut root) = serde_json::from_str::<Value>(body) else {
        return body.to_string();
    };
    if let Some(parts) = root.get_mut("parts").and_then(Value::as_array_mut) {
        if let Some(first) = parts
            .iter_mut()
            .find(|p| p.get("type").and_then(Value::as_str) == Some("text"))
        {
            let existing = first.get("text").and_then(Value::as_str).unwrap_or("");
            first["text"] = json!(format!("{block}\n\n{existing}"));
        }
    }
    serde_json::to_string(&root).unwrap_or_else(|_| body.to_string())
}

#[derive(Debug, serde::Deserialize)]
struct PoolAcquireIntent {
    task_id: String,
    target_task_branch: String,
    expected_pool_branch: String,
    expected_pool_sha: String,
    expected_base_sha: String,
    task_worktree_version: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PoolRecoveryClassification {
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
    let Ok(_git) = crate::worktree::pool_git_scope(repo_root, path, expected_base_sha) else { return false };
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


    };
}

pub use crate::worktree_runtime_items;
pub use crate::worktree_runtime_methods;
