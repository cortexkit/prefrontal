use crate::op_error::ManagerOpError;
use crate::worktree::{task_checkout::parse_worktree, HydrationOmission, TaskWorktree};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

pub const CONTINUED_DOC_SOURCE: &str = "_core_continued_doc_source";

pub fn continued_doc_source(hydration_prompt: Option<&str>) -> Option<String> {
    hydration_prompt
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|body| body[CONTINUED_DOC_SOURCE].as_str().map(str::to_owned))
}

pub fn find_retry_internal_docs_source(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    task_id: &str,
    continued_from: Option<&str>,
) -> Result<Option<(String, Option<(ManagerTaskRecord, TaskWorktree)>)>, ManagerOpError> {
    // Carry artifacts even when the retry starts from a fresh Git base.
    // A routing refusal can leave a planned checkout but no materialized files.
    if task.started_at.is_some() {
        return Ok(None);
    }
    let Some(item_id) = store
        .work_item_for_execution(task_id)
        .map_err(|error| ManagerOpError::store(error.to_string()))?
    else {
        return Ok(None);
    };
    let executions = store
        .executions(&item_id)
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
    let Some(index) = executions
        .iter()
        .position(|id| id == task_id)
        .filter(|&index| index > 0)
    else {
        return Ok(None);
    };
    let mut source = None;
    for id in executions[..index].iter().rev() {
        if continued_from.is_some_and(|continued| continued != id.as_str()) {
            continue;
        }
        let previous = store
            .get_task(id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if let Some((task, checkout)) = previous.and_then(|task| {
            let checkout = parse_worktree(&task).filter(|checkout| !checkout.pending_create)?;
            Some((task, checkout))
        }) {
            source = Some((task, checkout));
            break;
        }
    }
    Ok(Some((item_id, source)))
}

pub fn load_retry_internal_docs(
    store: &AlfonsoCoreStore,
    item_id: &str,
    previous: &ManagerTaskRecord,
    checkout: &crate::worktree::TaskWorktree,
    retry_created_at: i64,
) -> Result<Option<String>, String> {
    let path = &checkout.path;
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_dir() => {
            let primary = crate::worktree::primary_checkout(&checkout.repo_root).ok();
            let docs = crate::internal_docs::capture(path, primary.as_deref())?;
            serde_json::to_string(&docs)
                .map(Some)
                .map_err(|error| error.to_string())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let snapshot = store
                .delivery_snapshot_key_for_execution(&previous.background_task_id)
                .and_then(|key| {
                    key.map(|(item, generation)| store.get_delivery_snapshot(&item, generation))
                        .transpose()
                })
                .map_err(|error| error.to_string())?
                .flatten();
            // More than one attempt can use the same snapshot record. Check the work item,
            // base commit and time before carrying files from it.
            Ok(snapshot
                .filter(|snapshot| {
                    snapshot.work_item_id == item_id
                        && snapshot.base_sha == checkout.base_sha
                        && snapshot.built_at_ms
                            >= previous.started_at.unwrap_or(previous.time_created)
                        && snapshot.built_at_ms <= retry_created_at
                })
                .map(|snapshot| snapshot.internal_docs_json))
        }
        Ok(_) => Err(format!(
            "previous execution worktree is not a directory: {path}"
        )),
        Err(error) => Err(format!(
            "inspect previous execution worktree {path}: {error}"
        )),
    }
}

pub fn validate_continued_doc_attachments(
    worktree: &crate::worktree::TaskWorktree,
    prompt: Option<&str>,
    snapshot: &str,
) -> Result<(), String> {
    let paths = crate::worktree::hydration_attached_inputs(&worktree.repo_root, prompt);
    if !paths.is_empty() {
        let docs = crate::internal_docs::launch_doc_fingerprints(snapshot)?;
        for path in paths {
            crate::task_lifecycle::work_attachments::check_continued_doc(
                Path::new(&worktree.path),
                Path::new(&path),
                &docs,
            )
            .map_err(|error| error.message)?;
        }
    }
    Ok(())
}

pub fn hydrate_continued_doc_inputs(
    worktree: &mut TaskWorktree,
    hydration_prompt: &mut Option<String>,
    hydration_addendum: Option<&str>,
    carried_paths: Option<&[String]>,
    frozen_inputs: &std::collections::BTreeSet<String>,
    hydration_skips: &mut Vec<HydrationOmission>,
    launch_hashes: &mut BTreeMap<String, String>,
) -> Result<(), String> {
    if let Some(raw) = hydration_prompt {
        let mut body: Value = serde_json::from_str(raw).map_err(|error| error.to_string())?;
        body[crate::worktree::HYDRATION_CARRIED_INPUTS] = json!(carried_paths.unwrap_or(&[]));
        *raw = body.to_string();
    }
    hydration_skips.extend(crate::worktree::hydrate_task_context_with_frozen_inputs(
        worktree,
        hydration_prompt.as_deref(),
        hydration_addendum,
        frozen_inputs,
    )?);
    launch_hashes.extend(crate::internal_docs::copied_launch_hashes(&worktree.path));
    Ok(())
}

pub fn cleanup_failed_launch_checkout(
    cleanup_worktree: &TaskWorktree,
    unstarted: bool,
    message: String,
) -> String {
    if unstarted {
        // No worker has used this checkout. Keep the branch tip, but remove
        // the partial checkout before reporting that preparation failed.
        let removed = crate::worktree::remove_task_worktree(cleanup_worktree, false);
        if let Some(error) = removed.error {
            return format!("{message}; failed launch checkout cleanup: {error}");
        }
    }
    message
}

#[doc(hidden)]
pub async fn materialize_cold_launch(
    cfg: crate::worktree::WorktreesConfig,
    worktree: TaskWorktree,
    launch: crate::worktree::LaunchMemo,
    task_guard: WorktreeOpGuard,
    unstarted: bool,
) -> Result<TaskWorktree, WorktreeMaterializeError> {
    tokio::task::spawn_blocking(move || {
        let _launch = launch.enter();
        let _task_guard = task_guard;
        let cleanup_worktree = worktree.clone();
        crate::worktree::materialize_task_worktree(&cfg, worktree).map_err(|error| {
            WorktreeMaterializeError::Terminal(cleanup_failed_launch_checkout(
                &cleanup_worktree,
                unstarted,
                format!("worktree create: {error}"),
            ))
        })
    })
    .await
    .map_err(|e| {
        WorktreeMaterializeError::Retry(ManagerOpError::store(format!("worktree create join: {e}")))
    })?
}

pub fn worktree_cleanup_started(task: &ManagerTaskRecord) -> bool {
    worktree_cleanup_value(task, "cleanupValidateIntegration")
        .and_then(|value| value.as_bool())
        .is_some()
}

pub fn abort_intent_allows_cancel_cleanup(
    intent: &prefrontal_core::effects::types::EffectIntent,
) -> bool {
    use prefrontal_core::effects::types::EffectStatus;
    matches!(
        intent.status,
        EffectStatus::Completed | EffectStatus::Superseded
    ) || (intent.status == EffectStatus::Terminal
        && intent.error_code.as_deref() == Some("target_session_missing"))
}

pub fn worktree_cleanup_requires_validation(task: &ManagerTaskRecord) -> bool {
    worktree_cleanup_value(task, "cleanupValidateIntegration")
        .and_then(|value| value.as_bool())
        .unwrap_or(true)
}

pub fn worktree_cleanup_json(
    worktree: &crate::worktree::TaskWorktree,
    validate_integration: bool,
) -> Option<Value> {
    let mut value = serde_json::to_value(worktree).ok()?;
    value.as_object_mut()?.insert(
        "cleanupValidateIntegration".to_string(),
        json!(validate_integration),
    );
    Some(value)
}

/// A failed overflow snapshot leaves files with no durable copy. Keep the checkout
/// for recovery while the item is open. For closed work, give the owner seven days
/// after they receive the notice about recovering uncommitted files.
pub fn worktree_manual_recovery_required(task: &ManagerTaskRecord) -> bool {
    task.terminal_reason.as_deref() == Some("context_overflow_preservation_failed")
        || task
            .progress_json
            .as_deref()
            .and_then(|body| serde_json::from_str::<Value>(body).ok())
            .is_some_and(|progress| {
                progress[crate::work_run_state::BROCA_CONTEXT_REVIVAL_KEY]
                    ["retainWorktreeForRecovery"]
                    == true
            })
}

pub fn worktree_recovery_blocks_removal(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    now: i64,
) -> bool {
    worktree_manual_recovery_required(task)
        && !(super::reclaim_proof::overflow_retained(task)
            && store
                .get_task(&task.background_task_id)
                .ok()
                .flatten()
                .as_ref()
                .is_some_and(|fresh| {
                    super::reclaim_proof::closed_overflow_reclaim_due(store, fresh, now)
                }))
}
pub fn claim_named_worktree_op_slot(
    ops: &Arc<Mutex<HashMap<String, WorktreeOpInfo>>>,
    task_id: &str,
    name: &'static str,
) -> Option<WorktreeOpGuard> {
    let mut set = ops.lock().expect("worktree ops poisoned");
    if set.contains_key(task_id) {
        return None;
    }
    set.insert(
        task_id.to_string(),
        WorktreeOpInfo {
            name,
            started: Instant::now(),
            preservation: None,
        },
    );
    Some(WorktreeOpGuard {
        set: Arc::clone(ops),
        task_id: task_id.to_string(),
    })
}

pub async fn wait_for_worktree_slot(
    deadline: Instant,
    claim: impl Fn() -> Option<WorktreeOpGuard>,
    busy_reason: impl FnOnce() -> String,
) -> Result<WorktreeOpGuard, String> {
    if let Some(guard) = claim() {
        return Ok(guard);
    }
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(busy_reason());
        }
        tokio::time::sleep(remaining.min(std::time::Duration::from_millis(25))).await;
        if Instant::now() < deadline {
            if let Some(guard) = claim() {
                return Ok(guard);
            }
        }
    }
}

pub fn worktree_cleanup_value(task: &ManagerTaskRecord, field: &str) -> Option<Value> {
    task.worktree_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.get(field).cloned())
}

pub fn worktree_cleanup_completed(task: &ManagerTaskRecord) -> bool {
    worktree_cleanup_value(task, "cleanupCompletedAt")
        .and_then(|value| value.as_i64())
        .is_some()
}

pub fn finalized_cleanup_complete(store: &AlfonsoCoreStore, task: &ManagerTaskRecord) -> bool {
    task.finalized_at.is_some()
        && (worktree_cleanup_completed(task)
            || matches!(
                store.worktree_reclaimed_at(&task.background_task_id),
                Ok(Some(_))
            ))
}

pub fn finalized_git_free_husk(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    path: &std::path::Path,
) -> bool {
    task.finalized_at.is_some()
        && crate::worktree_reclaim::git_free_reclaim_candidate(path, None)
        && finalized_cleanup_complete(store, task)
}

/// When this process began and finished making a task's worktree ready for its worker
/// (re-materializing the directory and running the deferred cache hydration). The
/// initial-prompt give-up reads it: time spent here is the task's own preparation, not
/// a failure to deliver its first prompt, and a preparation that never finishes is
/// named as such instead of as an undeliverable prompt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorktreePreparation {
    pub started_at: i64,
    pub ready_at: Option<i64>,
}

/// Diagnostic facts for a live operation, never a durable lease to steal on age alone.
pub struct WorktreeOpInfo {
    pub name: &'static str,
    pub started: Instant,
    pub preservation: Option<Arc<crate::worktree::RetryPreservationControl>>,
}

/// The owning worker releases its claim on return or unwind; process exit clears all claims.
pub struct WorktreeOpGuard {
    pub set: Arc<Mutex<HashMap<String, WorktreeOpInfo>>>,
    pub task_id: String,
}

impl WorktreeOpGuard {
    pub fn set_retry_preservation(&self, control: Arc<crate::worktree::RetryPreservationControl>) {
        self.set
            .lock()
            .expect("worktree ops poisoned")
            .get_mut(&self.task_id)
            .expect("owned worktree slot")
            .preservation = Some(control);
    }
}

impl Drop for WorktreeOpGuard {
    fn drop(&mut self) {
        self.set
            .lock()
            .expect("worktree ops poisoned")
            .remove(&self.task_id);
        #[cfg(any(test, feature = "test-support"))]
        crate::worktree_runtime::notify_worktree_op_release_for_test(&self.task_id);
    }
}

/// The accept/reject decision from the synchronous worktree validation gate.
pub enum FinalizeVerdict {
    Accept,
    /// Directory AND branch are both gone: there is nothing left to validate,
    /// preserve, or delete, so the cleanup goal is already satisfied. Distinct
    /// from Reject because absence is not corruption: recording this as a
    /// refusal would make the reclaim cadence retry forever for each task and fill
    /// the log with REFUSED lines about directories that no longer exist.
    AlreadyReclaimed,
    Reject {
        code: &'static str,
        error: String,
    },
}

/// Validate a worktree for finalize-accept (cheap git metadata reads, run on the blocking pool):
/// verify a live directory is still on its task branch with no git operation in progress, resolve
/// HEAD, refuse on uninspectable status, refuse on authored uncommitted changes, and refuse when
/// committed changes are NOT integrated into the parent HEAD. Proven runtime droppings are safe to
/// discard with the directory. Mirrors TS `finalizeTask`'s gate.
pub fn finalize_validate_worktree(wt: &crate::worktree::TaskWorktree) -> FinalizeVerdict {
    finalize_validate_worktree_with_leftovers(wt, None)
}

fn finalize_validate_worktree_with_leftovers(
    wt: &crate::worktree::TaskWorktree,
    released_paths: Option<&mut Vec<String>>,
) -> FinalizeVerdict {
    use crate::worktree::{
        authored_leftovers_from_status_listing, classify_reclaim_status_listing,
        is_worktree_commit_integrated, reclaim_dirty_status_listing, require_worktree_branch_ready,
        resolve_worktree_head_sha, WorktreeDirtyClassification,
    };
    if let Err(refusal) = require_worktree_branch_ready(wt, "finalize the task worktree") {
        return FinalizeVerdict::Reject {
            code: refusal.code,
            error: refusal.message,
        };
    }
    let Some(head_sha) = resolve_worktree_head_sha(wt) else {
        // Neither the directory nor the branch resolves. When the directory is
        // ALSO absent, absence means "already reclaimed", not "cannot inspect":
        // the state cleanup wants is the state on disk, and refusing here made
        // the reclaim cadence retry gone directories forever. Only a PRESENT
        // directory whose git state cannot be read is genuine corruption.
        match std::path::Path::new(&wt.path).try_exists() {
            Ok(false) => return FinalizeVerdict::AlreadyReclaimed,
            _ => {
                return FinalizeVerdict::Reject {
                    code: "worktree_uninspectable",
                    error: "Cannot inspect the task worktree/branch. Resolve it manually, or reject the delivery with work(action=\"reject\").".to_string(),
                }
            }
        }
    };
    // A reclaimed directory (inactivity reclaim WIP-commits, removes the dir, KEEPS the branch)
    // is inspectable via the branch: accept verifies commits, and a missing working tree has no
    // dirty state by definition. Only an EXISTING directory gets the dirty gate: without this,
    // every task older than the reclamation timer becomes unfinalizeable.
    match std::path::Path::new(&wt.path).try_exists() {
        Ok(false) => {}
        Ok(true) => {
            // Check uncommitted changes FIRST: even when HEAD == baseSha (a worker that edited but
            // never committed): else finalize would remove the worktree and silently destroy those
            // edits.
            let dirty = match crate::worktree::task_git_scope(wt, &wt.branch).and_then(|_git| {
                let status = reclaim_dirty_status_listing(&wt.path)?;
                let dirty = classify_reclaim_status_listing(&wt.path, &wt.repo_root, &status)?;
                // Release logging can reuse the status taken at the dirty gate.
                // Preservation and any later removal checks still inspect the live checkout.
                if let Some(paths) = released_paths {
                    if let Ok(entries) = authored_leftovers_from_status_listing(&wt.path, &wt.repo_root, &status) {
                        paths.extend(entries.into_iter().map(|entry| entry.path));
                    }
                }
                Ok(dirty)
            }) {
                Ok(dirty) => dirty,
                Err(_) => {
                    return FinalizeVerdict::Reject {
                        code: "worktree_uninspectable",
                        error: "Cannot read the task worktree status. Resolve it manually, or reject the delivery with work(action=\"reject\").".to_string(),
                    }
                }
            };
            if matches!(dirty, WorktreeDirtyClassification::Authored) {
                return FinalizeVerdict::Reject {
                    code: "uncommitted_changes",
                    error: "Task worktree has uncommitted changes that are not integrated. Commit and merge them, or reject the delivery with work(action=\"reject\").".to_string(),
                };
            }
        }
        Err(e) => {
            return FinalizeVerdict::Reject {
                code: "worktree_uninspectable",
                error: format!("Cannot inspect the task worktree path: {e}. Resolve it manually, or reject the delivery with work(action=\"reject\")."),
            }
        }
    }
    if head_sha != wt.base_sha && !is_worktree_commit_integrated(wt, &head_sha) {
        return FinalizeVerdict::Reject {
            code: "commits_not_integrated",
            error: "Task commits are not integrated into the parent HEAD. Merge or cherry-pick them first, or reject the delivery with work(action=\"reject\").".to_string(),
        };
    }
    FinalizeVerdict::Accept
}

/// A finalized tree's validation verdict, or integrated commits with authored leftovers.
pub enum ReclaimVerdict {
    Finalize(FinalizeVerdict),
    /// The task's recorded outcome decides whether these uncommitted changes may be removed.
    DirtyLeftovers,
}

/// Validate the live state on each admitted retry. Cached refusals can delay admission but cannot
/// authorize deletion. A lasting ref holding the settled merge or accepted delivery can prove
/// that removing the task branch does not lose its commits.
pub fn reclaim_validate_worktree(
    wt: &crate::worktree::TaskWorktree,
    settled_merged_ref: Option<&str>,
    accepted_ref: Option<&str>,
) -> ReclaimVerdict {
    reclaim_validate_worktree_with_leftovers(wt, settled_merged_ref, accepted_ref, None)
}

pub fn reclaim_validate_worktree_with_leftovers(
    wt: &crate::worktree::TaskWorktree,
    settled_merged_ref: Option<&str>,
    accepted_ref: Option<&str>,
    released_paths: Option<&mut Vec<String>>,
) -> ReclaimVerdict {
    let settled_ref_integrated = || {
        settled_merged_ref
            .is_some_and(|reference| crate::worktree::ref_reachable_from_head(&wt.repo_root, reference))
            // A feature or window branch is also safe if a lasting ref holds the merge
            // and the task head is part of it.
            || settled_merged_ref.is_some_and(|reference| {
                crate::worktree::resolve_worktree_head_sha(wt).is_some_and(|head| {
                    crate::worktree::delivery_held_by_lasting_ref(&wt.repo_root, &head, reference)
                })
            })
            || accepted_ref.is_some_and(|reference| {
                crate::worktree::resolve_worktree_head_sha(wt).is_some_and(|head| {
                    crate::worktree::ref_contains_commit(&wt.repo_root, &head, reference)
                })
            })
    };
    match finalize_validate_worktree_with_leftovers(wt, released_paths) {
        FinalizeVerdict::Reject { code, .. }
            if code == "commits_not_integrated" && settled_ref_integrated() =>
        {
            ReclaimVerdict::Finalize(FinalizeVerdict::Accept)
        }
        FinalizeVerdict::Reject { code, error } if code == "uncommitted_changes" => {
            // The gate stops at the dirt before looking at commits; check them here so
            // uncommitted leftovers are only ever weighed on a branch whose commits landed.
            let commits_integrated =
                crate::worktree::resolve_worktree_head_sha(wt).is_some_and(|head| {
                    head == wt.base_sha || crate::worktree::is_worktree_commit_integrated(wt, &head)
                }) || settled_ref_integrated();
            if commits_integrated {
                ReclaimVerdict::DirtyLeftovers
            } else {
                ReclaimVerdict::Finalize(FinalizeVerdict::Reject { code, error })
            }
        }
        other => ReclaimVerdict::Finalize(other),
    }
}

pub fn work_item_releases_untracked(store: &AlfonsoCoreStore, task_id: &str) -> bool {
    match store.work_item_for_execution(task_id) {
        Ok(Some(item_id)) => store.get_item(&item_id).ok().flatten().is_some_and(|item| {
            matches!(
                item.status,
                prefrontal_core::work_graph::types::WorkItemStatus::Done
                    | prefrontal_core::work_graph::types::WorkItemStatus::Cancelled
            )
        }),
        Ok(None) => ManagerTaskStore::get_evaluation(store, task_id)
            .ok()
            .flatten()
            .is_some_and(|evaluation| {
                matches!(evaluation.outcome.as_str(), "finalized" | "discarded")
            }),
        Err(_) => false,
    }
}

/// Finalization alone is not settlement: a runnable work item can explicitly continue an
/// earlier execution. Only archive ignored output once the store records this delivery as settled.
pub fn execution_is_settled_for_reclaim(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
) -> bool {
    if task.finalized_at.is_none() {
        return false;
    }
    let task_id = &task.background_task_id;
    let legacy_settlement = || {
        ManagerTaskStore::get_evaluation(store, task_id)
            .ok()
            .flatten()
            .is_some_and(|evaluation| evaluation.outcome == "finalized")
    };
    match store.work_item_for_execution(task_id) {
        Ok(Some(item_id)) => store.settlement_context(&item_id).is_ok_and(|context| {
            context.status == prefrontal_core::work_graph::types::WorkItemStatus::Done
                && context.execution_task_id.as_deref() == Some(task_id.as_str())
                && (store
                    .completed_settlement(&item_id, context.execution_generation)
                    .is_ok_and(|settlement| settlement.is_some())
                    || legacy_settlement())
        }),
        Ok(None) => legacy_settlement(),
        Err(_) => false,
    }
}

pub fn uncarried_files_retain_checkout(store: &AlfonsoCoreStore, task: &ManagerTaskRecord) -> bool {
    uncarried_files_reclaim_hold(store, task).is_some()
}

/// Keep the worker's checkout until the owner settles or discards its delivery.
/// A durable delivery packet does not make the checkout disposable while review is open.
pub fn unsettled_delivery_retains_checkout(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
) -> bool {
    store.execution_has_unsettled_delivery(&task.background_task_id) != Ok(false)
}

pub fn uncarried_files_reclaim_hold(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
) -> Option<Value> {
    if work_item_releases_untracked(store, &task.background_task_id) {
        return None;
    }
    crate::internal_docs::reclaim_hold(task.worktree_json.as_deref())
}

pub fn settlement_uncarried_deletion_notes(
    wt: &crate::worktree::TaskWorktree,
    files: &[crate::internal_docs::SkippedDoc],
    notes: Option<String>,
) -> Option<String> {
    let Ok(root) = std::fs::canonicalize(&wt.path) else {
        return notes;
    };
    let mut rows = files
        .iter()
        .filter(|doc| {
            let path = root.join(&doc.path);
            std::fs::symlink_metadata(&path).is_ok_and(|metadata| metadata.is_file())
                && std::fs::canonicalize(&path).is_ok_and(|path| path.starts_with(&root))
        })
        .map(|doc| {
            format!(
                "  {} · {} bytes · not carried: will be deleted with the worktree",
                doc.path, doc.size
            )
        })
        .collect::<Vec<_>>();
    crate::internal_docs::cap_display_rows(&mut rows);
    if rows.is_empty() {
        return notes;
    }
    let mut lines = notes
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect::<Vec<_>>();
    for row in rows {
        let existing = row.split_once(" · not carried: ").and_then(|(prefix, _)| {
            lines
                .iter_mut()
                .find(|line| line.starts_with(prefix) && line.contains(" · not carried: "))
        });
        if let Some(line) = existing {
            if [
                crate::internal_docs::FILE_CAP_REASON,
                crate::internal_docs::TOTAL_CAP_REASON,
            ]
            .iter()
            .any(|reason| {
                line.ends_with(&format!(
                    " · not carried: {}",
                    crate::internal_docs::reason_label(reason)
                ))
            }) {
                line.push_str(" · will be deleted with the worktree");
            } else {
                *line = row;
            }
        } else {
            lines.push(row);
        }
    }
    Some(lines.join("\n"))
}

/// Where a task's leftovers patch goes: the task-output directory of its parent project, or
/// of the worktree's repository when the task recorded no parent directory.
pub fn leftovers_output_dir(
    task: Option<&ManagerTaskRecord>,
    wt: &crate::worktree::TaskWorktree,
) -> PathBuf {
    task.and_then(crate::task_output::task_output_path)
        .and_then(|path| path.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| Path::new(&wt.repo_root).join(crate::task_output::OUTPUT_DIR))
}

pub fn append_removed_checkout_files(response: &mut Value, files: Vec<String>) {
    if files.is_empty() {
        return;
    }
    let listing = files
        .iter()
        .map(|path| format!("  {}", path.escape_debug()))
        .collect::<Vec<_>>()
        .join("\n");
    let notes = response["notes"].as_str().unwrap_or_default();
    response["notes"] = json!(format!(
        "{notes}\nUncommitted files released with discarded checkout:\n{listing}"
    )
    .trim());
    response["removedUncommittedFiles"] = json!(files);
}

#[cfg(any(test, feature = "test-support"))]
pub static PLAN_WORKTREE_THREAD_RECORDER: Mutex<
    Option<Arc<dyn Fn(std::thread::ThreadId) + Send + Sync>>,
> = Mutex::new(None);

pub async fn plan_task_worktree_on_blocking_pool(
    config: crate::worktree::WorktreesConfig,
    task_id: String,
    description: String,
    parent_directory: String,
    base_ref: Option<String>,
) -> Result<(crate::worktree::TaskWorktree, Option<String>), crate::worktree::WorktreeError> {
    crate::call_keepalive::blocking::run_until_cancel(
        crate::call_keepalive::work_sender(),
        move || {
            crate::call_keepalive::blocking::check()
                .map_err(|error| crate::worktree::WorktreeError::Io(error.to_string()))?;
            #[cfg(any(test, feature = "test-support"))]
            if let Some(recorder) = PLAN_WORKTREE_THREAD_RECORDER
                .lock()
                .expect("plan worktree recorder poisoned")
                .clone()
            {
                recorder(std::thread::current().id());
            }
            crate::worktree::plan_task_worktree_with_base_notice(
                &config,
                &task_id,
                &description,
                &parent_directory,
                base_ref,
            )
        },
    )
    .await
    .map_err(|e| crate::worktree::WorktreeError::Io(format!("worktree plan join: {e}")))?
}

#[derive(Debug)]
pub enum WorktreeMaterializeError {
    Retry(ManagerOpError),
    Refused(String),
    Terminal(String),
}

#[derive(Debug, Default)]
pub struct WorktreeMaterialization {
    pub carried_paths: Option<Vec<String>>,
    pub worktree_include: Option<crate::worktree::worktree_include::Hydration>,
}

impl WorktreeMaterialization {
    pub fn preparation_fact(
        mut fact: String,
        skipped: &[crate::worktree::HydrationOmission],
        included: Option<&crate::worktree::worktree_include::Hydration>,
        carry: Option<&str>,
    ) -> String {
        let skipped = crate::worktree::hydration_skips_notice(skipped);
        for notice in [
            skipped.as_deref(),
            included.map(|report| report.notice()),
            carry,
        ]
        .into_iter()
        .flatten()
        {
            fact.push_str("\n\n");
            fact.push_str(notice);
        }
        fact
    }
}

impl From<ManagerOpError> for WorktreeMaterializeError {
    fn from(error: ManagerOpError) -> Self {
        Self::Retry(error)
    }
}
