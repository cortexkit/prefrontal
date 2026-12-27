//! Acquire or prepare a checkout and record the facts for its first prompt.

use super::host::CheckoutHost;
use super::pool::{pool_slot_matches_task, PoolAcquireIntent};
use super::remove::maybe_interfere_worktree_cas;
use super::Checkouts;
use crate::clock::now_ms;
use crate::op_error::ManagerOpError;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_runtime::service_items::{
    settings_for_repository, WorktreeMaterialization, WorktreeMaterializeError, WorktreeOpGuard,
};
use crate::worktree_runtime::WorktreeReadinessMode;
use prefrontal_core::manager::store::{
    ManagerTaskStore, WorktreeCasOutcome, WorktreePoolAdoptionOutcome, WorktreePoolCasOutcome,
    WorktreePoolRecord, WorktreePoolState,
};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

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

impl Checkouts {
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
        let Some(owner) = self
            .pool_roots()
            .await
            .and_then(|mut roots| roots.remove(&planned.repo_root))
            .filter(|root| root.eligible)
        else {
            return Ok((None, Some(task_guard)));
        };
        let task_id = task.background_task_id.clone();
        let planned = planned.clone();
        let cfg = cfg.clone();
        let preflight = tokio::time::timeout(Duration::from_millis(750), async {
            let Ok(digest) = crate::worktree::hydration_config_digest(&cfg, &planned.repo_root)
            else {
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
        let Some(claim) = self.slots.claim_pool_acquire(slot.pool_id) else {
            return Ok((None, Some(task_guard)));
        };
        let Some(slot_guard) = self.slots.claim_pool_slot(slot.pool_id) else {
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
        let WorktreePoolCasOutcome::Applied {
            row_version: claimed_version,
        } = claimed
        else {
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
        if !self.slots.pool_claim_live(slot.pool_id) {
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
                let result = self
                    .store
                    .transition_worktree_pool(
                        slot.pool_id,
                        claimed_version,
                        WorktreePoolState::Acquiring,
                        WorktreePoolState::Quarantined,
                        now_ms(),
                    )
                    .map_err(|e| {
                        ManagerOpError::store(format!("quarantine refused pool slot: {e}"))
                    })?;
                if matches!(result, WorktreePoolCasOutcome::Lost { .. }) {
                    return Err(WorktreeMaterializeError::Retry(ManagerOpError::store(
                        format!("pool checkout refusal lost its claim: {error}"),
                    )));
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
                let config =
                    settings_for_repository(&cfg, &planned.repo_root, &self.settings.project_root);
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
                    let label_cleanup =
                        crate::worktree::delete_pool_branch(&post.repo_root, &branch);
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
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] post-adoption hydration is pending for {task_id}"
                    );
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

    pub async fn materialize_pending_worktree(
        &self,
        host: &dyn CheckoutHost,
        task_id: &str,
    ) -> Result<WorktreeMaterialization, WorktreeMaterializeError> {
        let Some(task_guard) = self.slots.claim(task_id, "initial worktree preparation") else {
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
        let Some(mut task) = task else {
            return Ok(WorktreeMaterialization::default());
        };
        host.revalidate_task_root(&task, WorktreeReadinessMode::NewStart)
            .await
            .map_err(WorktreeMaterializeError::Retry)?;
        let Some(mut worktree) = parse_worktree(&task) else {
            return Ok(WorktreeMaterialization::default());
        };

        let attachments = worktree
            .pending_create
            .then(|| crate::task_lifecycle::work_attachments::recorded_list(&task))
            .flatten()
            .filter(|list| list.as_array().is_none_or(|paths| !paths.is_empty()));
        let unstarted = task.started_at.is_none() && task.session_id.is_none();
        if worktree.pending_create {
            let cfg = self
                .settings
                .worktrees
                .lock()
                .expect("worktrees poisoned")
                .clone();
            // Pool adoption saves pending_create: false before attachments are copied.
            // A cold checkout keeps it true until preparation finishes, so restarting
            // between checkout and copy does not lose the attachments.
            let (acquired, returned_task_guard) = if attachments.is_some() {
                (None, preparation_guard.take())
            } else {
                self.acquire_pool_worktree(
                    &task,
                    &worktree,
                    &cfg,
                    preparation_guard.take().expect("initial worktree guard"),
                    &launch,
                )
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
                if crate::worktree::branch_head_sha(&worktree.repo_root, &worktree.branch).is_some()
                {
                    let current_item =
                        self.store
                            .work_item_for_execution(task_id)
                            .map_err(|error| {
                                WorktreeMaterializeError::Retry(ManagerOpError::store(
                                    error.to_string(),
                                ))
                            })?;
                    let owners = self.store.list_worktree_owners().map_err(|error| {
                        WorktreeMaterializeError::Retry(ManagerOpError::store(error.to_string()))
                    })?;
                    for owner in owners {
                        let owner = owner.into_task_record();
                        let Some(previous) = parse_worktree(&owner) else {
                            continue;
                        };
                        if previous.repo_root != worktree.repo_root
                            || previous.branch != worktree.branch
                        {
                            continue;
                        }
                        let owner_item = self
                            .store
                            .work_item_for_execution(&owner.background_task_id)
                            .map_err(|error| {
                                WorktreeMaterializeError::Retry(ManagerOpError::store(
                                    error.to_string(),
                                ))
                            })?;
                        if owner.background_task_id != task_id
                            && (current_item.is_none() || current_item != owner_item)
                        {
                            return Err(WorktreeMaterializeError::Terminal(format!("target task branch {} belongs to work item {} (execution {}), not {}", worktree.branch, owner_item.as_deref().unwrap_or("unlinked"), owner.background_task_id, current_item.as_deref().unwrap_or(task_id))));
                        }
                        if let Some(tip) =
                            crate::worktree::branch_head_sha(&worktree.repo_root, &worktree.branch)
                        {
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
                    cfg,
                    worktree,
                    launch.clone(),
                    task_guard,
                    unstarted,
                )
                .await?;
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
            preparation_guard = self
                .slots
                .claim(task_id, "initial prerequisite preparation");
        }
        let preparation_guard = preparation_guard.ok_or_else(|| {
            WorktreeMaterializeError::Retry(ManagerOpError::store(
                "worktree operation won the preparation guard; retry launch",
            ))
        })?;
        // Use the same delivered settings for dependency hydration and preparation.
        let prepare_view = host
            .preparation_project_settings(std::path::Path::new(&worktree.repo_root))
            .await;
        let cfg = settings_for_repository(
            &self.settings.worktrees.lock().expect("worktrees poisoned"),
            &worktree.repo_root,
            &self.settings.project_root,
        );
        task.initial_prompt_json = task.initial_prompt_json.as_deref().map(|body| {
            crate::worktree::record_hydration_inputs(
                &worktree.repo_root,
                body,
                task.prompt.as_deref(),
            )
        });
        let hydration_prompt = task.initial_prompt_json.clone();
        let hydration_addendum = task.prompt.clone();
        let frozen_inputs = crate::worktree_runtime::unrecorded_frozen_inputs(
            self.enrichment.as_deref(),
            &self.store,
            &self.projects,
            task_id,
            hydration_prompt.as_deref(),
        )
        .await
        .map_err(|error| WorktreeMaterializeError::Retry(ManagerOpError::store(error)))?;
        let continued_from = crate::worktree_runtime::service_items::continued_doc_source(
            hydration_prompt.as_deref(),
        );
        let previous_internal_docs =
            crate::worktree_runtime::service_items::find_retry_internal_docs_source(
                &self.store,
                &task,
                task_id,
                continued_from.as_deref(),
            )
            .map_err(WorktreeMaterializeError::Retry)?;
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
        let (
            prepared,
            preparation_fact,
            worker_guide,
            launch_hashes_json,
            materialized,
            _preparation_guard,
            hydration_prompt,
        ) = match prepared_result {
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
        let constraints = match (&hydration_prompt, &self.enrichment) {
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
