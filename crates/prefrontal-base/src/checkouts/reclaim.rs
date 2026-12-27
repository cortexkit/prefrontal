//! Discover, admit, and settle disk-truth reclaim candidates.

use super::log::{
    log_changeable_worktree_reclaim_refusal, log_disk_truth_refusal, log_reclaim_stop_at,
    log_worktree_reclaim_settled,
};
use super::pool::{reclaim_pool_path_owners, PoolPathSnapshot};
use super::preserve::worktree_preservation_retry_due;
use super::remove::{maybe_interfere_worktree_cas, persist_worktree_cleanup_result};
use crate::health_snapshot::HealthStoreSnapshot;
use crate::task_lifecycle::work_recovery_items::broca_quota_record;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_reclaim::git_free_reclaim_candidate;
use crate::worktree_runtime::interrupted_attempt_carried;
use crate::worktree_runtime::service_items::{
    finalized_git_free_husk, uncarried_files_retain_checkout, unsettled_delivery_retains_checkout,
    worktree_cleanup_completed, worktree_cleanup_requires_validation,
    worktree_manual_recovery_required, worktree_recovery_blocks_removal,
};
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::manager::store::{ManagerTaskStore, WorktreeCasOutcome};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
#[cfg(any(test, feature = "test-support"))]
use std::time::Duration;

#[derive(Clone, Copy)]
pub struct WorktreeReclaimWindow {
    pub now: i64,
    pub timeout: i64,
    pub review_grace_ms: i64,
}

pub struct DiskReclaimCleanup<'a> {
    pub candidate: &'a crate::disk_truth::DiskTruthCandidate,
    pub task_for_cleanup: &'a Option<crate::worktree_reclaim::TaskAnnotation>,
    pub bound: &'a Option<crate::worktree::TaskWorktree>,
    pub claimed_version: Option<i64>,
    pub filesystem_only: bool,
    pub missing_registration: bool,
    pub finalized_husk: bool,
    pub window: WorktreeReclaimWindow,
    pub pool_owners: &'a Mutex<Vec<ManagerTaskRecord>>,
    pub overflow_clean_only: bool,
}

/// How often the worktree inactivity-reclaim pass runs (it stats every candidate directory).
pub const WORKTREE_RECLAIM_INTERVAL_MS: i64 =
    crate::worktree_runtime::reclaim_retry::RECLAIM_PASS_MS;

// Markers are a seven-day signal. Hourly cleanup bounds stale retention without
// restatting the historical backlog on every ten-minute admission pass.
pub const WORKTREE_MARKER_PRUNE_INTERVAL_MS: i64 = 60 * 60 * 1_000;
pub const WORKTREE_MARKER_PRUNE_CHUNK: usize = 2_000;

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
        !task
            .started_at
            .zip(record.get("observedAt").and_then(Value::as_i64))
            .is_some_and(|(started, observed)| observed < started)
    });
    let provider_cutoff =
        task.terminal_reason.as_deref() == Some(crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED);
    if quota.is_none() && !provider_cutoff && !task.resume_allowed && !interrupted {
        return false;
    }
    let failure_at = task.completed_at.unwrap_or(task.time_updated);
    let reset_at = if interrupted {
        None
    } else {
        quota
            .as_ref()
            .and_then(|record| record.get("resetsAtMs").and_then(Value::as_i64))
            .or_else(|| {
                if !provider_cutoff {
                    return None;
                }
                let quota = task
                    .last_error
                    .as_deref()
                    .and_then(crate::worker_liveness::parse_host_rate_limit_text)?;
                let delay_ms = i64::try_from(quota.retry_after_secs)
                    .unwrap_or(i64::MAX)
                    .saturating_mul(1_000);
                Some(failure_at.saturating_add(delay_ms))
            })
    };
    let deadline = reset_at
        .map(|reset| reset.saturating_add(review_grace_ms))
        .unwrap_or_else(|| failure_at.saturating_add(24 * 60 * 60_000));
    now < deadline
}

fn task_terminal_class_for_worktree_reclaim(
    task: &ManagerTaskRecord,
) -> Option<crate::worktree_reclaim::TerminalClass> {
    task.task_state
        .as_deref()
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

pub fn task_is_terminal_for_worktree_reclaim(task: &ManagerTaskRecord) -> bool {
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

pub fn evidence_consult_lookup(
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
    let row = store
        .get_task(&candidate.task_id)
        .map_err(|error| error.to_string());
    disk_truth_task_lookup_for_row(
        store,
        candidate,
        row.as_ref().map(Option::as_ref).map_err(Clone::clone),
        now,
        review_grace_ms,
    )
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
    if task.finalized_at.is_none()
        && store.is_closed_older_execution(&task.background_task_id) != Ok(false)
    {
        return crate::worktree_reclaim::TaskLookup::RetainedForResume;
    }
    let overflow_reclaim =
        crate::worktree_runtime::reclaim_proof::overflow_notice_due(store, task, now)
            && store.execution_has_closed_work_item(&task.background_task_id) == Ok(false)
            && parse_worktree(task)
                .as_ref()
                .is_some_and(crate::worktree::clean_reclaim::ready);
    if worktree_manual_recovery_required(task) && !overflow_reclaim {
        return crate::worktree_reclaim::TaskLookup::RetainedForManualRecovery;
    }
    if uncarried_files_retain_checkout(store, task) {
        return crate::worktree_reclaim::TaskLookup::RetainedForUncarriedFiles;
    }
    if unsettled_delivery_retains_checkout(store, task) {
        return crate::worktree_reclaim::TaskLookup::RetainedForResume;
    }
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
        candidate,
        annotation.worktree.as_ref(),
        || finalized_git_free_husk(store, task, &candidate.path),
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
    } else if overflow_reclaim {
        crate::worktree_reclaim::TaskLookup::NotifiedCleanOverflow(annotation)
    } else if crate::worktree_runtime::reclaim_proof::detached_running(task) {
        crate::worktree_reclaim::TaskLookup::DetachedCandidate(annotation)
    } else if finalized_git_free_husk(store, task, &candidate.path) {
        crate::worktree_reclaim::TaskLookup::FinalizedHusk(annotation)
    } else {
        crate::worktree_reclaim::TaskLookup::Present(annotation)
    }
}

pub fn worktree_retained_for_task(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    now: i64,
) -> bool {
    worktree_recovery_blocks_removal(store, task, now)
        || uncarried_files_retain_checkout(store, task)
        || unsettled_delivery_retains_checkout(store, task)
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
) -> Result<
    crate::worktree_reclaim::ReclaimAdmission,
    crate::worktree_reclaim::ReclaimRefusal,
>;

/// A disk candidate admitted for removal, with what the removal needs to repeat its checks.
pub struct DiskReclaimPrepared {
    pub candidate: crate::disk_truth::DiskTruthCandidate,
    pub identity_version: i64,
    pub bound: Option<crate::worktree::TaskWorktree>,
    pub admission: crate::worktree_reclaim::ReclaimAdmission,
    pub admit: DiskReclaimAdmit,
    pub missing_registration: bool,
    pub finalized_husk: bool,
    pub filesystem_only: bool,
    pub retry_attempt: crate::worktree_runtime::reclaim_retry::Attempt,
}

/// Decide whether one enumerated checkout is admitted for removal on this pass. Blocking: it
/// reads task and pool rows, inspects the checkout, may run `git worktree list`, and records retry
/// state. Returns None, after logging any refusal, when the checkout is not removed this pass.
#[allow(clippy::too_many_arguments)]
pub fn prefilter_disk_reclaim_candidate(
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
    if crate::worktree_runtime::reclaim_retry::cooling_down(
        &candidate.path,
        crate::worktree_runtime::reclaim_retry::Leg::Disk,
        now,
    ) {
        return None;
    }
    if !worktree_preservation_retry_due(health_store_snapshot, &candidate.task_id, now) {
        return None;
    }
    // One read of the task row serves both the identity record and the admission lookup.
    let row = store
        .get_task(&candidate.task_id)
        .map_err(|error| error.to_string());
    if let Ok(Some(task)) = &row {
        if crate::worktree_runtime::reclaim_proof::detached_running(task)
            && !worktree_reclaim_due(store, task, now, timeout, review_grace_ms)
        {
            return None;
        }
        crate::worktree_runtime::reclaim_proof::post_missing_overflow_notice(store, task, now);
    }
    let task_lookup = disk_truth_task_lookup_for_row(
        store,
        &candidate,
        row.as_ref().map(Option::as_ref).map_err(Clone::clone),
        now,
        review_grace_ms,
    );
    let identity_task = row.ok().flatten();
    let identity_version = identity_task
        .as_ref()
        .map_or(0, |task| task.worktree_version);
    let bound = identity_task.as_ref().and_then(parse_worktree);
    let _folder = crate::worktree_runtime::janitor::project_io::enter(
        bound
            .as_ref()
            .map_or(candidate.path.as_path(), |wt| Path::new(&wt.repo_root)),
    );
    if let crate::worktree_reclaim::TaskLookup::LookupFailed(error) = &task_lookup {
        log_disk_truth_refusal(
            &candidate,
            Some(&candidate.task_id),
            "task_lookup",
            error,
            now,
        );
        return None;
    }
    let pool_lookup = pool_snapshot.lookup(&candidate);
    if matches!(
        pool_lookup,
        crate::worktree_reclaim::PoolLookup::LookupFailed
    ) {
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
    let finalized_husk = matches!(
        task_lookup,
        crate::worktree_reclaim::TaskLookup::FinalizedHusk(_)
    );
    let ordinary_admit: DiskReclaimAdmit = if finalized_husk {
        crate::worktree_reclaim::admit_finalized_husk
    } else {
        crate::worktree_reclaim::admit_candidate
    };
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
    let missing_registration = !finalized_husk
        && (ordinary.is_ok() || lost_registration.is_ok())
        && crate::worktree_reclaim::has_missing_worktree_registration_in(
            &candidate,
            &mut registrations
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
    let filesystem_only = finalized_husk
        || missing_registration
        || git_free_reclaim_candidate(&candidate.path, bound.as_ref());
    // The final revalidations in the removal repeat the admission that applies to this checkout.
    let admit: DiskReclaimAdmit = if missing_registration {
        crate::worktree_reclaim::admit_missing_registration_candidate
    } else {
        ordinary_admit
    };
    let admission = match if missing_registration {
        lost_registration
    } else {
        ordinary
    } {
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
        &candidate.path,
        bound.as_ref().filter(|_| !finalized_husk),
        &candidate.task_id,
        crate::worktree_runtime::reclaim_retry::task_state(
            identity_task.as_ref(),
            settled_ref.as_deref(),
        ),
        settled_ref,
        now,
        crate::worktree_runtime::reclaim_retry::Leg::Disk,
    )?;
    Some(DiskReclaimPrepared {
        candidate,
        identity_version,
        bound,
        admission,
        admit,
        missing_registration,
        finalized_husk,
        filesystem_only,
        retry_attempt,
    })
}

pub fn persist_identity_reclaim_refusal(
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
        if task.worktree_version == expected_worktree_version
            && !worktree_cleanup_completed(&task)
            && parse_worktree(&task).as_ref() == Some(worktree)
        {
            persist_worktree_cleanup_result(
                store,
                task_id,
                worktree,
                expected_worktree_version,
                Some(&message),
                Some(reason),
                worktree_cleanup_requires_validation(&task),
                now,
            );
        }
    }
}

pub fn worktree_for_disk_candidate(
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
            path,
            crate::worktree_runtime::reclaim_retry::Leg::Disk,
            now,
        )
    })
}

/// Stop reconsidering a checkout whose refusal does not need a retry, but only if the stored row
/// has not changed since inspection. If the conditional write loses or the store is unavailable,
/// leave the checkout eligible and log the retryable refusal instead.
pub fn settle_stable_worktree_reclaim_refusal(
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

/// The merged ref a work settlement recorded for this execution, when the task is the
/// execution its work item settled.
pub fn settled_merged_ref_for_task(store: &AlfonsoCoreStore, task_id: &str) -> Option<String> {
    let item_id = store.work_item_for_execution(task_id).ok().flatten()?;
    let context = store.settlement_context(&item_id).ok()?;
    if context.execution_task_id.as_deref() != Some(task_id) {
        return None;
    }
    context
        .existing_merged_ref
        .filter(|reference| !reference.trim().is_empty())
}

#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_POST_CACHE_PURGE_EDIT: Mutex<Option<String>> = Mutex::new(None);

/// Task id whose candidate gets a transient immediate entry (created, then deleted) after the
/// sweep's witness, the way macOS Spotlight's importer touches a freshly written directory.
#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_POST_WITNESS_TRANSIENT_ENTRY: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
pub fn inject_post_witness_transient_entry(candidates: &[crate::disk_truth::DiskTruthCandidate]) {
    let mut target = RECLAIM_POST_WITNESS_TRANSIENT_ENTRY.lock().unwrap();
    let Some(candidate) = candidates
        .iter()
        .find(|candidate| target.as_deref() == Some(&candidate.task_id))
    else {
        return;
    };
    target.take();
    // Avoid the names used by macOS Spotlight's metadata server (`mds`). That isolates the
    // directory's own mtime from the witness's separate exclusion for those names.
    let transient = candidate.path.join("transient-entry.tmp");
    std::fs::write(&transient, b"").unwrap();
    std::fs::remove_file(&transient).unwrap();
    // Move the directory's own mtime past the witness even on a same-millisecond run, so the
    // directory-mtime signal this transient produces is guaranteed to be visible.
    prefrontal_test_support::set_fixture_modified(
        &candidate.path,
        std::time::UNIX_EPOCH + Duration::from_millis((candidate.newest_mtime_ms + 1_000) as u64),
    )
    .unwrap();
    assert_ne!(
        crate::disk_truth::newest_immediate_entry_mtime_ms(&candidate.path).unwrap(),
        candidate.newest_mtime_ms,
        "the transient entry must move the newest immediate-entry mtime"
    );
}

#[cfg(any(test, feature = "test-support"))]
pub fn inject_post_cache_purge_edit(candidates: &[crate::disk_truth::DiskTruthCandidate]) {
    let mut target = RECLAIM_POST_CACHE_PURGE_EDIT.lock().unwrap();
    let Some(candidate) = candidates
        .iter()
        .find(|candidate| target.as_deref() == Some(&candidate.task_id))
    else {
        return;
    };
    target.take();
    let path = candidate.path.join("post-purge-edit.txt");
    std::fs::write(&path, "work written after cache purge\n").unwrap();
    // Force a distinct immediate-entry mtime even on a fast, same-millisecond sweep.
    prefrontal_test_support::set_fixture_modified(
        &path,
        std::time::UNIX_EPOCH + Duration::from_millis((candidate.newest_mtime_ms + 1_000) as u64),
    )
    .unwrap();
}
