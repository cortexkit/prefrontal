//! Keep checkout changes and record preservation outcomes before removal.

use super::host::CheckoutHost;
use super::log::{
    log_kept_worktree_head_mismatch, log_reclaim_stop, log_removed_checkout_files,
    log_worktree_operation_in_progress_once,
};
use super::reclaim::{settled_merged_ref_for_task, WORKTREE_RECLAIM_INTERVAL_MS};
use super::remove::{
    persist_worktree_cleanup_result, reclaim_husk_after_git_failure, ScheduledWorktreeRemoval,
};
use super::Checkouts;
use crate::clock::now_ms;
use crate::health_snapshot::HealthStoreSnapshot;
use crate::system_reminder::system_reminder;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_runtime::service_items::{
    leftovers_output_dir, reclaim_validate_worktree_with_leftovers, work_item_releases_untracked,
    FinalizeVerdict, ReclaimVerdict,
};
use prefrontal_core::manager::store::{ManagerTaskStore, WorktreeCasOutcome};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

// Preservation may write patches, commits, and refusal rows, but never releases the caller's guards.
#[allow(clippy::too_many_arguments)]
pub fn preserve_scheduled_worktree_removal(
    store_try: &AlfonsoCoreStore,
    run: &ScheduledWorktreeRemoval,
    filesystem_only: bool,
    clean_mismatch: bool,
    retry_refusal: &Option<Arc<Mutex<String>>>,
    mark_removal_failed: &impl Fn(),
    kept_try: &Mutex<Option<KeptLeftovers>>,
    refused_try: &Mutex<Option<String>>,
) -> Option<(i64, Option<String>)> {
    let ScheduledWorktreeRemoval {
        task_id: task_id_try,
        wt: wt_try,
        intent_version,
        cleanup_run: fresh,
        delete_branch,
        validate_integration,
        reason,
        resume_branch_cleanup,
    } = run;
    let intent_version = *intent_version;
    let validate_integration = *validate_integration;
    let delete_branch = *delete_branch;
    let mut cleanup_version = intent_version;
    let mut kept_tip = None;
    let _git = if filesystem_only || !Path::new(&wt_try.path).is_dir() {
        None
    } else {
        match crate::worktree::task_git_scope(wt_try, task_id_try) {
            Ok(scope) => Some(scope),
            Err(error) => {
                mark_removal_failed();
                persist_worktree_cleanup_result(
                    store_try,
                    task_id_try,
                    wt_try,
                    intent_version,
                    Some(&error),
                    Some(&error),
                    validate_integration,
                    now_ms(),
                );
                return None;
            }
        }
    };
    let mut preserved_unintegrated: Option<&'static str> = None;
    let release_untracked = work_item_releases_untracked(store_try, task_id_try);
    if store_try.is_closed_older_execution(task_id_try).ok()?
        || crate::worktree_runtime::reclaim_proof::overflow_retained(fresh)
    {
        crate::task_lifecycle::work_service::WorkService::prepare_discard_internal_docs_from_store(
            store_try, fresh, wt_try,
        )
        .commit();
    }
    let validate =
        !filesystem_only && !clean_mismatch && !resume_branch_cleanup && validate_integration;
    let mut released_paths =
        if !validate && !filesystem_only && !resume_branch_cleanup && release_untracked {
            crate::worktree::authored_reclaim_leftovers(&wt_try.path, &wt_try.repo_root)
                .map(|entries| {
                    entries
                        .into_iter()
                        .map(|entry| entry.path)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };
    // Save a settled task's leftover edits as a patch even when Git has no commit author configured.
    if validate {
        let settled_ref = settled_merged_ref_for_task(store_try, &task_id_try);
        let accepted_ref = crate::worktree::accepted_delivery_ref(&task_id_try);
        match reclaim_validate_worktree_with_leftovers(
            &wt_try,
            settled_ref.as_deref(),
            Some(&accepted_ref),
            release_untracked.then_some(&mut released_paths),
        ) {
            ReclaimVerdict::DirtyLeftovers => {
                let task_row = store_try.get_task(&task_id_try).ok().flatten();
                let decision = task_row
                    .as_ref()
                    .map(|task| terminal_leftover_decision(store_try, task))
                    .unwrap_or(LeftoverDecision::Keep {
                        decision: "with no settlement record",
                        settled: false,
                    });
                // A patch can't hold a staged version that differs from the file on disk, or the
                // changes inside a submodule. The checkout is then the only copy.
                let beyond_patch = matches!(decision, LeftoverDecision::Release(_))
                    && crate::worktree::patch_omits_changes(wt_try).unwrap_or(true);
                let decision = match decision {
                    LeftoverDecision::Release(decision) if beyond_patch => LeftoverDecision::Keep {
                        decision,
                        settled: true,
                    },
                    other => other,
                };
                match decision {
                    LeftoverDecision::Release(decision) => {
                        if !release_untracked {
                            if let Err(message) =
                                crate::worktree::preflight_reclaim_untracked(&wt_try.path)
                            {
                                mark_removal_failed();
                                log_reclaim_stop(&wt_try.path, &message, &format!(
                                    "[{PREFRONTAL_MODULE_ID}] ERROR: finalized worktree removal REFUSED for {}: {message}; directory and branch retained for reclaim", wt_try.path,
                                ));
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
                    LeftoverDecision::Keep { decision, .. }
                        if !beyond_patch && (fresh.finalized_at.is_some() || release_untracked) =>
                    {
                        if let Err(message) = preserve_finalized_checkout_before_removal(
                            store_try,
                            run,
                            task_row.as_ref(),
                            decision,
                            true,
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
                                store_try,
                                &task_id_try,
                                &wt_try,
                                intent_version,
                                Some(&message),
                                Some(&message),
                                validate_integration,
                                now_ms(),
                            );
                            return None;
                        }
                        preserved_unintegrated = Some("uncommitted_changes");
                    }
                    LeftoverDecision::Keep { decision, settled } => {
                        if let Some(refusal) = &retry_refusal {
                            *refusal.lock().unwrap() = "uncommitted_changes".into();
                        }
                        let paths = crate::worktree::authored_reclaim_leftovers(
                            &wt_try.path,
                            &wt_try.repo_root,
                        )
                        .map(|leftovers| {
                            leftovers
                                .into_iter()
                                .map(|entry| entry.path)
                                .collect::<Vec<_>>()
                        })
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
                            Some(KeptLeftovers {
                                decision,
                                settled,
                                paths,
                                beyond_patch,
                            });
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
                    store_try,
                    run,
                    task_row.as_ref(),
                    "finalized",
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
                preserved_unintegrated = Some(code);
            }
            ReclaimVerdict::Finalize(FinalizeVerdict::Reject { code, error }) => {
                if let Some(refusal) = &retry_refusal {
                    *refusal.lock().unwrap() = code.into();
                }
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
        preserve_discarded_leftovers(store_try, &task_id_try, &wt_try);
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
            *refused_try.lock().expect("refused worktree slot poisoned") = Some(message);
            return None;
        }
    }
    if !filesystem_only && delete_branch {
        match preserve_task_tip_before_branch_deletion(
            store_try,
            &task_id_try,
            &wt_try,
            &mut cleanup_version,
            clean_mismatch,
            now_ms(),
        ) {
            Ok(tip) => kept_tip = tip,
            Err(error) => {
                // A lost worktree-version fence is a concurrent write, retried on
                // the next pass; any other failure to record the tip backs off.
                let fence_lost = store_try
                    .get_task(&task_id_try)
                    .ok()
                    .flatten()
                    .is_some_and(|task| task.worktree_version != cleanup_version);
                if !fence_lost {
                    mark_removal_failed();
                }
                persist_worktree_cleanup_result(
                    store_try,
                    &task_id_try,
                    &wt_try,
                    cleanup_version,
                    Some(&error),
                    Some(&error),
                    validate_integration,
                    now_ms(),
                );
                return None;
            }
        }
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

#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_WIP_COMMIT_FAILURE: Mutex<Option<ForcedReclaimWipCommitFailure>> =
    Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
pub struct ForcedReclaimWipCommitFailure {
    pub path: String,
    pub remaining: usize,
    pub error: String,
}

pub fn commit_reclaim_worktree_changes(
    worktree_path: &str,
    task_id: &str,
    base_sha: &str,
) -> crate::worktree::WipCommitOutcome {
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

/// Cleanup metadata is not part of the launch-time TaskWorktree. Preserve the
/// uncarried-file hold for the same checkout and the tip only for the same run.
pub(crate) fn carry_recorded_worktree_tip(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    value: &mut Value,
) {
    let Some(task) = store.get_task(task_id).ok().flatten() else {
        return;
    };
    let Some(record) = task
        .worktree_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    else {
        return;
    };
    if record["path"] != worktree.path
        || record["branch"] != worktree.branch
        || record["repoRoot"] != worktree.repo_root
        || record["baseSha"] != worktree.base_sha
    {
        return;
    }
    if let Some(hold) = record.get("uncarriedReclaimHold") {
        value["uncarriedReclaimHold"] = hold.clone();
    }
    if record["tipRunStartedAt"].as_i64() != Some(task.started_at.unwrap_or(task.time_created)) {
        return;
    }
    for key in ["tipSha", "tipRunStartedAt", "tipRecordedAt"] {
        if let Some(field) = record.get(key) {
            value[key] = field.clone();
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub static FAIL_AFTER_TASK_TIP_RECORD: Mutex<Option<String>> = Mutex::new(None);

/// Commit the observed tip to the store, then keep the object reachable, before
/// any branch deletion, which must then expect the returned tip.
/// On a crash between the writes the original branch still
/// holds the object; on a retry the store CAS and update-ref are safe to repeat.
pub(crate) fn preserve_task_tip_before_branch_deletion(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    expected_worktree_version: &mut i64,
    preserve_base_tip: bool,
    now: i64,
) -> Result<Option<String>, String> {
    let task = store
        .get_task(task_id)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "task disappeared before tip recording".to_string())?;
    if task.worktree_version != *expected_worktree_version {
        return Err("worktree changed before tip recording; branch retained".into());
    }
    let mut value: Value = serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
        .map_err(|error| error.to_string())?;
    if value["path"] != worktree.path
        || value["branch"] != worktree.branch
        || value["repoRoot"] != worktree.repo_root
        || value["baseSha"] != worktree.base_sha
    {
        return Err("worktree identity changed before tip recording; branch retained".into());
    }
    let tip = crate::worktree::task_branch_tip_for_cleanup(worktree)
        .map_err(|error| error.to_string())?;
    let Some(tip) = tip else {
        // Older records can have an already-reaped branch and no tip. There is
        // no branch left to delete, and cleanup must not invent provenance.
        return Ok(None);
    };
    value["tipSha"] = json!(tip);
    value["tipRunStartedAt"] = json!(task.started_at.unwrap_or(task.time_created));
    value["tipRecordedAt"] = json!(now);
    match store
        .set_worktree(task_id, &value.to_string(), *expected_worktree_version, now)
        .map_err(|error| error.to_string())?
    {
        WorktreeCasOutcome::Applied { new_version } => *expected_worktree_version = new_version,
        WorktreeCasOutcome::Lost { .. } => {
            return Err("tip recording lost its worktree fence; branch retained".into())
        }
    }
    #[cfg(any(test, feature = "test-support"))]
    {
        let mut target = FAIL_AFTER_TASK_TIP_RECORD
            .lock()
            .expect("tip record hook poisoned");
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

/// Whole-worktree reclaim removes the regenerable build output along with everything else. Copy
/// the task's declared completion artifacts out of those directories first, so `work show` can
/// still point at them. A failed copy is logged, not blocking: reclaim has its own retention
/// rules, and holding a whole checkout for one artifact would pin its disk indefinitely.
pub fn preserve_declared_artifacts_before_reclaim(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
) {
    // Reading declarations is a store query; listing the build-output directories runs git.
    // Most tasks declare nothing, so skip the git work for them.
    let declared = match crate::artifact_preservation::declared_artifacts_for_task(store, task_id) {
        Ok(paths) => paths,
        Err(error) => {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not read declared artifacts before checkout removal task_id={task_id}: {error}");
            return;
        }
    };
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
pub struct KeptLeftovers {
    pub decision: &'static str,
    pub settled: bool,
    pub paths: Vec<String>,
    /// The checkout is kept because its changes don't fit in the patch that would replace it.
    pub beyond_patch: bool,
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
pub fn settled_leftover_instructions(branch: &str) -> String {
    format!(
        "To keep these files, either commit them on the task branch {branch} and integrate that commit, or copy them out of the worktree and then delete them there. Once no uncommitted output remains, the next reclaim pass removes the worktree; the recorded settlement stays as it is."
    )
}

/// The leftover paths for a refusal or wake: at most 20 named, then a count of the rest.
pub fn listed_leftover_paths(paths: &[String]) -> String {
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
    let Ok(_git) = crate::worktree::task_git_scope(wt, task_id) else {
        return;
    };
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
            .map(|leftovers| {
                leftovers
                    .into_iter()
                    .map(|entry| entry.path)
                    .collect::<Vec<_>>()
            })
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
        return match crate::worktree::commit_released_worktree_changes(
            &wt.path,
            task_id,
            &wt.base_sha,
        ) {
            crate::worktree::WipCommitOutcome::Failed(error) => Err(refusal(format!(
                "could not commit the uncommitted work onto the task branch: {error}."
            ))),
            crate::worktree::WipCommitOutcome::SkippedUntracked(_) => Err(refusal(
                "untracked files appeared while checking the checkout for removal.".into(),
            )),
            crate::worktree::WipCommitOutcome::Clean
            | crate::worktree::WipCommitOutcome::Committed(_) => Ok(()),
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
    let ScheduledWorktreeRemoval {
        task_id,
        wt,
        delete_branch,
        ..
    } = run;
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
    if *delete_branch
        && task.is_some_and(|task| {
            crate::worktree_runtime::service_items::execution_is_settled_for_reclaim(store, task)
        })
    {
        crate::worktree::preserve_settled_checkout_before_removal(wt, task_id)
            .map_err(|error| format!("finalized_preservation_failed: {error}"))
    } else {
        preserve_cancelled_checkout_before_removal(task_id, wt, release_untracked).map_err(
            |error| {
                error.replacen(
                    "cancel_preservation_failed",
                    "finalized_preservation_failed",
                    1,
                )
            },
        )
    }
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
    pub fn affects_core_health(&self) -> bool {
        !self.terminal
            && self.retry_count >= PRESERVATION_FAILURE_SURFACE_RETRIES
            && !matches!(
                self.error_code,
                Some("worktree_head_mismatch" | WORKTREE_SKIPPED_UNTRACKED)
            )
    }
}

pub fn worktree_preservation_retry_due(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    task_id: &str,
    now: i64,
) -> bool {
    snapshot
        .lock()
        .expect("health snapshot poisoned")
        .worktree_preservation_failures
        .iter()
        .find(|row| row.task_id == task_id)
        .is_none_or(|row| {
            !row.terminal && row.owner_wait_witness.is_none() && now >= row.next_retry_at
        })
}

pub fn worktree_preservation_waits_for_owner(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    task_id: &str,
) -> bool {
    snapshot
        .lock()
        .expect("health snapshot poisoned")
        .worktree_preservation_failures
        .iter()
        .any(|row| row.task_id == task_id && row.owner_wait_witness.is_some())
}

pub fn note_worktree_preservation_owner_wait(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    candidate: &crate::disk_truth::DiskTruthCandidate,
    paths: crate::worktree::SkippedUntrackedReclaimPaths,
) -> String {
    let path = candidate.path.to_string_lossy().into_owned();
    let task_id = &candidate.task_id;
    let crate::worktree::SkippedUntrackedReclaimPaths {
        witness,
        total,
        sample,
    } = paths;
    let detail = format!("{WORKTREE_SKIPPED_UNTRACKED}: {total} excluded untracked paths remain in {path}: {sample:?}");
    let mut snapshot = snapshot.lock().expect("health snapshot poisoned");
    snapshot
        .worktree_preservation_failures
        .retain(|row| &row.task_id != task_id);
    snapshot
        .worktree_preservation_failures
        .push(WorktreePreservationFailureRow {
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
    let more = if more > 0 {
        format!(", and {more} more")
    } else {
        String::new()
    };
    snapshot.worktree_skipped_untracked_notices.insert(task_id.clone(), format!(
        "Background task {task_id} finished, but its checkout at {path} still holds {total} untracked files that its branch doesn't have: {listed}{more}. The repository doesn't ignore them, so prefrontal keeps the checkout rather than delete them. Delete those files, or discard the task, which removes the checkout with them. Ignoring that folder in the repository's .gitignore stops this for later workers."
    ));
    detail
}

pub fn preservation_retry_backoff_ms(retry_count: usize) -> i64 {
    // The first surfaced failure gets another try on the next cadence. Persistent failures
    // back off exponentially to an hour, but never exhaust their right to retry.
    let exponent = retry_count
        .saturating_sub(PRESERVATION_FAILURE_SURFACE_RETRIES)
        .min(3);
    (WORKTREE_RECLAIM_INTERVAL_MS * (1_i64 << exponent)).min(60 * 60_000)
}

pub fn note_worktree_preservation_failure(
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
        let terminal = terminalizable && 1 >= PRESERVATION_FAILURE_TERMINAL_RETRIES;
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

pub fn clear_worktree_preservation_failure(
    snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
    task_id: &str,
) {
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
pub fn preservation_exhausted_marker(task: &ManagerTaskRecord) -> Option<Value> {
    serde_json::from_str::<Value>(task.worktree_json.as_deref().unwrap_or("null"))
        .ok()?
        .get("cleanup")
        .filter(|cleanup| {
            cleanup.get("status").and_then(Value::as_str) == Some("failed")
                && cleanup.get("reason").and_then(Value::as_str) == Some("preservation_exhausted")
        })
        .cloned()
}

/// Write the exhausted-preservation record onto the task row: the work show
/// cleanup slot already renders status/reason/lastError in both show surfaces,
/// so the record needs no new view. Best effort under compare-and-swap: a lost
/// write means another writer moved the row, and the in-memory terminal row
/// still stops retries for this process while the next pass re-ensures the
/// marker from that row.
pub fn record_preservation_exhausted(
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
    let mut value: Value = serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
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
pub fn terminal_preservation_row(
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
pub fn ensure_terminal_preservation_row(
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
            terminal_at: marker
                .get("failedAt")
                .and_then(Value::as_i64)
                .unwrap_or(now),
        });
}

impl Checkouts {
    /// Tell the head that launched the task, once per task, that its terminal worktree was kept because
    /// it holds uncommitted changes its outcome does not release. The wake names the path and dirty
    /// files; for an unsettled task it names the discard operation that releases the worktree, and for a
    /// settled one it says how to keep the files instead (never discard). The deterministic effect
    /// id is the "once": an existing intent under it means the wake was already sent or is in flight.
    pub(super) async fn notify_parent_of_kept_worktree(
        host: &impl CheckoutHost,
        task_id: &str,
        wt: &crate::worktree::TaskWorktree,
        kept: KeptLeftovers,
    ) {
        use crate::checkouts::preserve::{listed_leftover_paths, settled_leftover_instructions};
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
        host.post_worktree_retention_notice(task_id, format!("worktree-kept-{task_id}"), text)
            .await;
    }

    /// A changed HEAD belongs to the task's head, not to core's service health. Use the same
    /// parent routing and deterministic intent identity as the kept-output notification.
    pub(super) async fn notify_parent_of_worktree_head_mismatch(
        host: &impl CheckoutHost,
        task_id: &str,
        wt: &crate::worktree::TaskWorktree,
        error: &str,
    ) {
        let text = system_reminder(&format!(
            "Background task {task_id} is finished, but its worktree at {} is no longer on its recorded task branch {}. Prefrontal kept the worktree rather than saving its output on the wrong branch. {error} To release it, switch the worktree back to its task branch, or move its uncommitted files elsewhere. Prefrontal then removes it on its next cleanup pass.",
            wt.path, wt.branch
        ));
        host.post_worktree_retention_notice(
            task_id,
            format!("worktree-head-mismatch-{task_id}"),
            text,
        )
        .await;
    }

    /// A cancel, discard, or release kept the checkout because its uncommitted work could not
    /// be preserved first. `error` names the files; the effect id makes this one notice.
    pub(super) async fn notify_parent_of_cancel_preservation_refusal(
        host: &impl CheckoutHost,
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
        host.post_worktree_retention_notice(
            task_id,
            format!("worktree-cancel-preservation-{task_id}"),
            text,
        )
        .await;
    }

    /// Health refreshes retain preservation rows, so reconcile them even when the disk walk
    /// no longer admits the directory (for example, after removal or fresh checkout activity).
    pub async fn reconcile_preservation_failures(&self, host: &impl CheckoutHost) {
        use crate::checkouts::preserve::clear_worktree_preservation_failure;
        let failures = self
            .health
            .lock()
            .expect("health snapshot poisoned")
            .worktree_preservation_failures
            .clone();
        for failure in failures {
            let folder = crate::worktree_runtime::janitor::project_io::enter(&failure.path);
            if let Some(witness) = &failure.owner_wait_witness {
                // The owner wait watches one leftover file. Once it is gone, the full
                // preservation check runs again: it reclaims the checkout, or picks
                // another leftover that still blocks reclaim to watch.
                if matches!(Path::new(&failure.path).join(witness).symlink_metadata(), Err(error) if matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory))
                    || work_item_releases_untracked(self.store.as_ref(), &failure.task_id)
                {
                    clear_worktree_preservation_failure(&self.health, &failure.task_id);
                }
                continue;
            }
            if matches!(Path::new(&failure.path).try_exists(), Ok(false)) {
                clear_worktree_preservation_failure(&self.health, &failure.task_id);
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
                clear_worktree_preservation_failure(&self.health, &failure.task_id);
                continue;
            }
            drop(folder);
            let _folder = crate::worktree_runtime::janitor::project_io::enter(&wt.repo_root);
            let Some(guard) = self
                .slots
                .claim(&failure.task_id, "preservation revalidation")
            else {
                continue;
            };
            let snapshot = Arc::clone(&self.health);
            let task_id = failure.task_id.clone();
            let worktree = wt.clone();
            let checked = tokio::task::spawn_blocking(move || {
                let _guard = guard;
                let result = crate::worktree::require_worktree_branch_ready(
                    &worktree,
                    "preserve and reclaim the inactive worktree",
                );
                if result.is_ok() {
                    clear_worktree_preservation_failure(&snapshot, &task_id);
                }
                result
            })
            .await;
            if let Ok(Err(error)) = checked {
                if error.code == "worktree_head_mismatch" {
                    Self::notify_parent_of_worktree_head_mismatch(
                        host,
                        &failure.task_id,
                        &wt,
                        &error.to_string(),
                    )
                    .await;
                }
            }
        }
    }

    pub async fn send_reclaim_notices(&self, host: &impl CheckoutHost) {
        use crate::checkouts::preserve::PRESERVATION_FAILURE_TERMINAL_RETRIES;
        // Blocking reclaim workers cannot dispatch owner wakes. Drain their notices before
        // the sweep cadence gate, so a refusal is routed on the next maintenance tick.
        let notices = std::mem::take(
            &mut self
                .health
                .lock()
                .expect("health snapshot poisoned")
                .worktree_retention_notices,
        );
        for (task_id, error) in notices {
            host.post_worktree_retention_notice(&task_id, format!("worktree-untracked-retained-{task_id}"), system_reminder(&format!("Background task {task_id}: reclaim kept its worktree rather than hashing or deleting untracked scratch. {error}"))).await;
        }
        let skipped = std::mem::take(
            &mut self
                .health
                .lock()
                .expect("health snapshot poisoned")
                .worktree_skipped_untracked_notices,
        );
        for (task_id, text) in skipped {
            host.post_worktree_retention_notice(
                &task_id,
                format!("worktree-skipped-untracked-retained-{task_id}"),
                system_reminder(&text),
            )
            .await;
        }
        // Terminal preservation failures notify the owner once (the effect id
        // deduplicates across passes): the checkout is kept, retries stop, and
        // the exact remaining paths stay on the task's work show record.
        let exhausted = std::mem::take(
            &mut self
                .health
                .lock()
                .expect("health snapshot poisoned")
                .worktree_exhausted_notices,
        );
        for (task_id, error) in exhausted {
            let path = self
                .health
                .lock()
                .expect("health snapshot poisoned")
                .worktree_preservation_failures
                .iter()
                .find(|row| row.task_id == task_id)
                .map(|row| row.path.clone())
                .unwrap_or_else(|| "its recorded path".to_string());
            host.post_worktree_retention_notice(&task_id, format!("worktree-preservation-exhausted-{task_id}"), system_reminder(&format!("Background task {task_id}: worktree preservation failed {PRESERVATION_FAILURE_TERMINAL_RETRIES} consecutive times, so core recorded preservation as exhausted and will not retry it. The worktree is kept at {path}; the exact remaining paths are in the task's work show cleanup record. Discard the task to remove the worktree. Last error: {error}"))).await;
        }
    }
}
