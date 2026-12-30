//! Discover, admit, and settle disk-truth reclaim candidates.

use super::host::CheckoutHost;
use super::log::{
    log_changeable_worktree_reclaim_refusal, log_disk_truth_refusal, log_reclaim_stop_at,
    log_worktree_reclaim_settled,
};
use super::pool::{reclaim_pool_path_owners, PoolPathSnapshot};
use super::preserve::worktree_preservation_retry_due;
use super::remove::{
    maybe_interfere_worktree_cas, persist_worktree_cleanup_result, QueuedDiskRemoval,
};
use super::Checkouts;
use crate::health_snapshot::HealthStoreSnapshot;
use crate::projects_consumer::ProjectsConsumer;
use crate::task_lifecycle::work_recovery_items::broca_quota_record;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_reclaim::git_free_reclaim_candidate;
use crate::worktree_runtime::interrupted_attempt_carried;
use crate::worktree_runtime::service_items::{
    finalized_cleanup_complete, finalized_git_free_husk, leftovers_output_dir,
    uncarried_files_retain_checkout, unsettled_delivery_retains_checkout,
    work_item_releases_untracked, worktree_cleanup_completed, worktree_cleanup_requires_validation,
    worktree_manual_recovery_required, worktree_recovery_blocks_removal,
};
use crate::worktree_runtime::timing as worktree_timing;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::manager::store::{ManagerTaskStore, WorktreeCasOutcome};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Copy)]
pub struct WorktreeReclaimWindow {
    pub now: i64,
    pub timeout: i64,
    pub review_grace_ms: i64,
}

pub struct DiskReclaimCleanup<'a> {
    pub candidate: &'a crate::disk_truth::DiskTruthCandidate,
    pub config: &'a crate::worktree::WorktreesConfig,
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
    let source = candidate.consult_id.strip_prefix("source-");
    match ConsultStore::get_consult(store, source.unwrap_or(&candidate.consult_id)) {
        Ok(Some(consult)) => crate::worktree_reclaim::EvidenceConsultLookup::Present {
            // The panel checkout may be the only copy of ignored attachments. A clean source
            // checkout has no attachment bytes and can be rebuilt from the pinned commit.
            terminal: consult.phase.is_terminal()
                && (source.is_some()
                    || serde_json::from_str::<Vec<serde_json::Value>>(
                        &consult.evidence_includes_json,
                    )
                    .is_ok_and(|includes| includes.is_empty())),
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
    if store.folder_checkout_repair_pending(&task.background_task_id) != Ok(false) {
        return crate::worktree_reclaim::TaskLookup::RetainedForManualRecovery;
    }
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
        // These checkouts stay on purpose: their task still runs or may be resumed, the
        // pool or the finalizer looks after them, or they are too new. No removal failed.
        Err(
            crate::worktree_reclaim::ReclaimRefusal::TaskIsLive
            | crate::worktree_reclaim::ReclaimRefusal::ResumeRetention
            | crate::worktree_reclaim::ReclaimRefusal::PoolSlot
            | crate::worktree_reclaim::ReclaimRefusal::FinalizeOwnsCleanup
            | crate::worktree_reclaim::ReclaimRefusal::TooYoung,
        ) => return None,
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

impl Checkouts {
    pub async fn sweep_evidence_candidates(
        &self,
        candidates: Vec<crate::disk_truth::EvidenceWorktreeCandidate>,
        now: i64,
    ) -> usize {
        use crate::checkouts::reclaim::evidence_consult_lookup;
        use crate::checkouts::remove::{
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
            let _folder = crate::worktree_runtime::janitor::project_io::enter(&candidate.path);
            let lookup = evidence_consult_lookup(self.store.as_ref(), &candidate);
            if crate::worktree_reclaim::admit_evidence_candidate(candidate.clone(), lookup, now)
                .is_err()
            {
                continue;
            }
            let store = Arc::clone(&self.store);
            let consult_id = candidate
                .consult_id
                .strip_prefix("source-")
                .unwrap_or(&candidate.consult_id)
                .to_string();
            let removed = run_bounded_worktree_removal(
                worktree_removal_permits(),
                || self.slots.claim(&consult_id, "evidence reclaim"),
                move |guard| {
                    let _guard = guard;
                    let candidate =
                        crate::disk_truth::revalidate_evidence_candidate(&candidate).ok()?;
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
                    let candidate =
                        match crate::disk_truth::revalidate_evidence_candidate(&candidate) {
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
                    let result =
                        crate::worktree::remove_evidence_worktree_after_teardown(&candidate.path);
                    drop(teardown_guard);
                    result.removed.then_some(())
                },
            )
            .await
            .and_then(Result::ok)
            .flatten()
            .is_some();
            reclaimed += usize::from(removed);
        }
        reclaimed
    }

    pub async fn schedule_disk_worktree_removal(
        &self,
        host: &(impl CheckoutHost + Clone + 'static),
        prepared: DiskReclaimPrepared,
        queued: QueuedDiskRemoval,
        window: WorktreeReclaimWindow,
    ) {
        use crate::checkouts::log::log_disk_truth_refusal;
        use crate::checkouts::reclaim::persist_identity_reclaim_refusal;
        #[cfg(any(test, feature = "test-support"))]
        use crate::checkouts::remove::record_scheduled_worktree_removal;
        use crate::checkouts::remove::{run_bounded_worktree_removal, worktree_removal_permits};
        let WorktreeReclaimWindow { now, .. } = window;
        let config = self
            .settings
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .clone();
        let DiskReclaimPrepared {
            candidate,
            identity_version,
            bound,
            admission,
            admit,
            missing_registration,
            finalized_husk,
            filesystem_only,
            retry_attempt,
        } = prepared;
        if !filesystem_only {
            let Some(worktree) = bound.as_ref() else {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "execution_binding_missing",
                    "Git candidate has no recorded repository provenance",
                    now,
                );
                return;
            };
            let _folder = crate::worktree_runtime::janitor::project_io::enter(&worktree.repo_root);
            if let Err(refusal) = crate::execution_binding::verify_removal(
                self.projects.load(),
                Arc::clone(&self.store),
                &config,
                &candidate.task_id,
                worktree,
                crate::execution_binding::RemovalKind::Checkout,
            )
            .await
            {
                persist_identity_reclaim_refusal(
                    self.store.as_ref(),
                    &candidate.task_id,
                    worktree,
                    identity_version,
                    &refusal,
                    now,
                );
                return;
            }
        }
        let ops = self.slots.clone();
        let task_id = candidate.task_id.clone();
        let store = Arc::clone(&self.store);
        let health_store_snapshot = Arc::clone(&self.health);
        let identity_consumer = self.projects.load();
        let host = host.clone();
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
            let stopped = if admission.special
                == Some(crate::worktree_reclaim::SpecialReclaim::Detached)
            {
                let proof = async {
                    let task = store.get_task(&task_id).ok()??;
                    if task.session_id.as_deref().is_none_or(str::is_empty) {
                        return None;
                    }
                    let status = tokio::time::timeout(
                        Duration::from_secs(3),
                        host.prompt_session_status(&task),
                    )
                    .await
                    .ok()?;
                    crate::worktree_runtime::reclaim_proof::StoppedDetached::observe(&task, status)
                }
                .await;
                if proof.is_none() {
                    retry_attempt.abandon();
                    return;
                }
                proof
            } else {
                None
            };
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
                    Self::reclaim_disk_worktree_held(
                        &store,
                        &health_store_snapshot,
                        DiskReclaimPrepared {
                            candidate,
                            identity_version,
                            bound,
                            admission,
                            admit,
                            missing_registration,
                            finalized_husk,
                            filesystem_only,
                            retry_attempt,
                        },
                        window,
                        identity_consumer,
                        config,
                        mismatch_try,
                        stopped,
                    );
                },
            )
            .await;
            let mismatch = mismatch_slot
                .lock()
                .expect("head mismatch slot poisoned")
                .take();
            if let Some((wt, error)) = mismatch {
                Self::notify_parent_of_worktree_head_mismatch(&host, &notify_task_id, &wt, &error)
                    .await;
            }
        });
        #[cfg(any(test, feature = "test-support"))]
        record_scheduled_worktree_removal(&watched_task_id, removal);
        #[cfg(not(any(test, feature = "test-support")))]
        drop(removal);
    }

    // Operation and queue guards remain with the caller while this worker owns the retry record.
    fn reclaim_disk_worktree_held(
        store: &Arc<AlfonsoCoreStore>,
        health_store_snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
        prepared: DiskReclaimPrepared,
        window: WorktreeReclaimWindow,
        identity_consumer: Arc<dyn ProjectsConsumer>,
        config: crate::worktree::WorktreesConfig,
        mismatch_try: Arc<Mutex<Option<(crate::worktree::TaskWorktree, String)>>>,
        stopped: Option<crate::worktree_runtime::reclaim_proof::StoppedDetached>,
    ) {
        use crate::checkouts::log::log_disk_truth_refusal;
        use crate::checkouts::pool::{disk_truth_pool_lookup, reclaim_pool_path_owners};
        use crate::checkouts::reclaim::{
            disk_truth_task_lookup, persist_identity_reclaim_refusal, task_annotation_for_reclaim,
            task_is_terminal_for_worktree_reclaim, worktree_resume_retention_active,
        };
        use crate::checkouts::remove::maybe_interfere_worktree_cas;
        let DiskReclaimPrepared {
            identity_version,
            bound,
            admission,
            admit,
            missing_registration,
            finalized_husk,
            filesystem_only,
            mut retry_attempt,
            ..
        } = prepared;
        let WorktreeReclaimWindow {
            now,
            timeout,
            review_grace_ms,
        } = window;
        if !filesystem_only || missing_registration {
            let Some(worktree) = bound.as_ref() else {
                log_disk_truth_refusal(
                    &admission.candidate,
                    Some(&admission.candidate.task_id),
                    "preservation",
                    "missing registration has no recorded repository or branch; directory retained",
                    now,
                );
                return;
            };
            use crate::execution_binding::RemovalKind;
            let kind = if missing_registration {
                RemovalKind::MissingRegistration
            } else {
                RemovalKind::Checkout
            };
            if let Err(refusal) = crate::execution_binding::verify_removal_sync(
                identity_consumer,
                Arc::clone(store),
                &config,
                &admission.candidate.task_id,
                worktree,
                kind,
            ) {
                persist_identity_reclaim_refusal(
                    store.as_ref(),
                    &admission.candidate.task_id,
                    worktree,
                    identity_version,
                    &refusal,
                    now,
                );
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
        match crate::worktree::probe_worktree_bridge_alive(&candidate.path.to_string_lossy()) {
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
        let teardown_guard =
            match crate::worktree::begin_worktree_teardown(&candidate.path.to_string_lossy()) {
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
        let admission_message = crate::worktree_reclaim::disk_truth_admission_text(&admission);
        let candidate = admission.candidate.clone();
        match crate::worktree::probe_worktree_bridge_alive(&candidate.path.to_string_lossy()) {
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

        if filesystem_only
            && !(if missing_registration {
                crate::worktree_reclaim::has_missing_worktree_registration(&candidate)
            } else {
                git_free_reclaim_candidate(
                    &candidate.path,
                    admission
                        .task
                        .as_ref()
                        .filter(|_| !finalized_husk)
                        .and_then(|task| task.worktree.as_ref()),
                )
            })
        {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "identity_changed",
                "filesystem-only candidate gained Git metadata or an execution binding",
                now,
            );
            drop(teardown_guard);
            return;
        }
        let overflow =
            admission.special == Some(crate::worktree_reclaim::SpecialReclaim::CleanOverflow);
        let task_for_cleanup = if admission.task.is_some() {
            match store.get_task(&candidate.task_id) {
                Ok(Some(task))
                    if (task_is_terminal_for_worktree_reclaim(&task)
                        || stopped.is_some_and(|proof| proof.still_current(&task)))
                        && (if finalized_husk {
                            finalized_cleanup_complete(store, &task)
                        } else {
                            missing_registration || task.finalized_at.is_none() || overflow
                        })
                        && (if overflow {
                            crate::worktree_runtime::reclaim_proof::overflow_retained(&task)
                        } else {
                            !worktree_manual_recovery_required(&task)
                        })
                        && !(uncarried_files_retain_checkout(store.as_ref(), &task)
                            || unsettled_delivery_retains_checkout(store.as_ref(), &task))
                        && !worktree_resume_retention_active(
                            store.as_ref(),
                            &task,
                            now,
                            review_grace_ms,
                        ) =>
                {
                    let mut annotation = task_annotation_for_reclaim(&task);
                    let Ok(recycled_pool_pointer) =
                        crate::worktree_reclaim::validate_disk_reclaim_pointer(
                            &candidate,
                            annotation.worktree.as_ref(),
                            || finalized_husk,
                        )
                    else {
                        return;
                    };
                    if recycled_pool_pointer {
                        annotation.worktree = None;
                    }
                    // The row is stamped reclaimed only after the directory is gone.
                    // Every check between here and the removal can still keep the
                    // directory, and a row stamped reclaimed while its directory exists
                    // drops out of the unfinalized-task and known-path listings.
                    let overflow_row = overflow.then_some(task.row_version);
                    if overflow_row.is_some() && filesystem_only {
                        return;
                    }
                    Some((
                        annotation,
                        task.worktree_version,
                        overflow_row,
                        recycled_pool_pointer,
                    ))
                }
                Ok(Some(_)) | Ok(None) | Err(_) => {
                    drop(teardown_guard);
                    return;
                }
            }
        } else {
            None
        };
        let (task_for_cleanup, claimed_version, overflow_row, recycled_pool_pointer) =
            match task_for_cleanup {
                Some((annotation, version, overflow_row, recycled)) => {
                    (Some(annotation), Some(version), overflow_row, recycled)
                }
                None => (None, None, None, false),
            };
        // Confirm the checkout version and delivery hold again just before deletion.
        let pool_owners = Mutex::new(Vec::new());
        let row_unchanged = || -> bool {
            let Some(expected_version) = claimed_version else {
                return true;
            };
            match reclaim_pool_path_owners(store.as_ref(), &candidate, now, review_grace_ms) {
                Ok(Some(owners)) => *pool_owners.lock().unwrap() = owners,
                Ok(None) => {
                    if !matches!(
                        store.worktree_path_has_other_owner(
                            &candidate.task_id,
                            &candidate.path.to_string_lossy(),
                        ),
                        Ok(false)
                    ) {
                        return false;
                    }
                }
                Err(_) => return false,
            }
            maybe_interfere_worktree_cas(store.as_ref(), &candidate.task_id);
            let detail = match store.get_task(&candidate.task_id) {
                Ok(Some(current))
                    if current.worktree_version == expected_version
                        && (!finalized_husk
                            || finalized_git_free_husk(store, &current, &candidate.path))
                        && (!recycled_pool_pointer
                            || crate::worktree_reclaim::points_to_recycled_pool_slot(
                                &candidate,
                                parse_worktree(&current).as_ref(),
                            ))
                        && stopped.is_none_or(|proof| proof.still_current(&current))
                        && overflow_row.is_none_or(|version| version == current.row_version)
                        && !unsettled_delivery_retains_checkout(store.as_ref(), &current) =>
                {
                    return true
                }
                Ok(Some(current)) => format!(
                    "task row changed before reclaim (version {})",
                    current.worktree_version
                ),
                Ok(None) => "task row disappeared before reclaim".to_string(),
                Err(error) => error.to_string(),
            };
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "task_cas",
                &detail,
                now,
            );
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
        match crate::worktree::probe_worktree_bridge_alive(&candidate.path.to_string_lossy()) {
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
        Self::apply_disk_worktree_reclaim(
            store,
            health_store_snapshot,
            DiskReclaimCleanup {
                candidate: &candidate,
                config: &config,
                task_for_cleanup: &task_for_cleanup,
                // Removing the planned directory does not reclaim the slot named in the row.
                claimed_version: claimed_version.filter(|_| !recycled_pool_pointer),
                bound: &bound,
                filesystem_only,
                missing_registration,
                finalized_husk,
                window,
                pool_owners: &pool_owners,
                overflow_clean_only: overflow_row.is_some(),
            },
            teardown_guard,
            &mut retry_attempt,
            row_unchanged,
            admission_message,
            mismatch_try,
        );
    }

    // All final read/admission fences passed. Keep the marker through preservation and row writes.
    fn apply_disk_worktree_reclaim(
        store: &Arc<AlfonsoCoreStore>,
        health_store_snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
        cleanup: DiskReclaimCleanup<'_>,
        teardown_guard: crate::worktree::WorktreeTeardownGuard,
        retry_attempt: &mut crate::worktree_runtime::reclaim_retry::Attempt,
        row_unchanged: impl Fn() -> bool,
        admission_message: String,
        mismatch_try: Arc<Mutex<Option<(crate::worktree::TaskWorktree, String)>>>,
    ) {
        use crate::checkouts::log::{
            log_disk_truth_refusal, log_kept_worktree_head_mismatch, log_removed_checkout_files,
            log_worktree_reclaim_admission, reclaim_stop_log_throttle,
        };
        use crate::checkouts::preserve::{
            clear_worktree_preservation_failure, commit_reclaim_worktree_changes,
            ensure_terminal_preservation_row, note_worktree_preservation_failure,
            note_worktree_preservation_owner_wait, preservation_exhausted_marker,
            preserve_declared_artifacts_before_reclaim, record_preservation_exhausted,
            terminal_preservation_row, PRESERVATION_FAILURE_TERMINAL_RETRIES,
        };
        #[cfg(any(test, feature = "test-support"))]
        use crate::checkouts::ready::{
            RECLAIM_BRANCH_READY_ERROR_IDENTITY_BREAK, RECLAIM_BRANCH_READY_IDENTITY_REFUSALS,
        };
        use crate::checkouts::reclaim::worktree_for_disk_candidate;
        let DiskReclaimCleanup {
            candidate,
            config,
            task_for_cleanup,
            bound,
            claimed_version,
            filesystem_only,
            missing_registration,
            finalized_husk,
            window,
            pool_owners,
            overflow_clean_only,
        } = cleanup;
        let now = window.now;
        log_worktree_reclaim_admission(admission_message);
        if retry_attempt.defer_if_git_unavailable(filesystem_only) {
            return;
        }
        // Either the durable exhaustion marker or the terminal row stops preservation retries.
        // An explicit discard can still remove the checkout and clear the marker.
        let exhausted_marker = store
            .get_task(&candidate.task_id)
            .ok()
            .flatten()
            .and_then(|task| preservation_exhausted_marker(&task));
        let exhausted_row = terminal_preservation_row(&health_store_snapshot, &candidate.task_id);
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
            if !(if missing_registration {
                crate::worktree_reclaim::has_missing_worktree_registration(&candidate)
            } else {
                git_free_reclaim_candidate(
                    &candidate.path,
                    task_for_cleanup
                        .as_ref()
                        .filter(|_| !finalized_husk)
                        .and_then(|task| task.worktree.as_ref()),
                )
            }) {
                drop(teardown_guard);
                return;
            }
            let branch = task_for_cleanup
                .as_ref()
                .and_then(|task| task.worktree.as_ref())
                .map(|worktree| worktree.branch.clone())
                .filter(|branch| !branch.is_empty());
            (None, branch, None)
        } else {
            worktree_for_disk_candidate(&candidate, task_for_cleanup.as_ref())
        };
        let mut preservation_failure = None;
        if let Some(worktree) = worktree.as_ref() {
            preserve_declared_artifacts_before_reclaim(
                store.as_ref(),
                &candidate.task_id,
                worktree,
            );
        }
        let result = if overflow_clean_only {
            let Some(worktree) = worktree else {
                return;
            };
            crate::worktree::clean_reclaim::remove_after_teardown(&worktree, config, row_unchanged)
        } else if let Some(worktree) = worktree {
            let kept = crate::worktree::KeptCheckout::observe(&worktree).with_package_sets(config);
            let git = crate::worktree::task_git_scope(&worktree, &candidate.task_id);
            match git
                .as_ref()
                .map_err(|message| crate::worktree::WorktreeStateRefusal {
                    code: "worktree_uninspectable",
                    message: message.clone(),
                })
                .and_then(|_| {
                    crate::worktree::require_worktree_branch_ready(
                        &worktree,
                        "preserve and reclaim the inactive worktree",
                    )
                }) {
                Ok(()) => match if work_item_releases_untracked(store.as_ref(), &candidate.task_id)
                {
                    let paths = crate::worktree::authored_reclaim_leftovers(
                        &worktree.path,
                        &worktree.repo_root,
                    )
                    .map(|entries| {
                        entries
                            .into_iter()
                            .map(|entry| entry.path)
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                    log_removed_checkout_files(&candidate.task_id, &paths);
                    crate::worktree::commit_released_worktree_changes(
                        &worktree.path,
                        &candidate.task_id,
                        &worktree.base_sha,
                    )
                } else {
                    commit_reclaim_worktree_changes(
                        &worktree.path,
                        &candidate.task_id,
                        &worktree.base_sha,
                    )
                } {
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
                        if let Err(error) =
                            crate::disk_truth::revalidate_candidate_identity(candidate)
                        {
                            log_disk_truth_refusal(
                                candidate,
                                Some(&candidate.task_id),
                                "pre_cleanup_identity",
                                &error,
                                now,
                            );
                            drop(teardown_guard);
                            return;
                        }
                        let detail = note_worktree_preservation_owner_wait(
                            &health_store_snapshot,
                            candidate,
                            paths,
                        );
                        retry_attempt.defer_to_preservation_retry();
                        log_disk_truth_refusal(
                            candidate,
                            Some(&candidate.task_id),
                            "preservation",
                            &detail,
                            now,
                        );
                        drop(teardown_guard);
                        return;
                    }
                    crate::worktree::WipCommitOutcome::Failed(error) => {
                        let preservation_error = format!("WIP preservation failed: {error}");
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
                            clear_worktree_preservation_failure(
                                &health_store_snapshot,
                                &candidate.task_id,
                            );
                            health_store_snapshot
                                .lock()
                                .expect("health snapshot poisoned")
                                .worktree_retention_notices
                                .insert(candidate.task_id.clone(), error.clone());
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
                                health_store_snapshot
                                    .lock()
                                    .expect("health snapshot poisoned")
                                    .worktree_exhausted_notices
                                    .insert(candidate.task_id.clone(), preservation_error.clone());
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
                        health_store_snapshot
                            .lock()
                            .expect("health snapshot poisoned")
                            .worktree_exhausted_notices
                            .insert(candidate.task_id.clone(), preservation_error.clone());
                    }
                    retry_attempt.defer_to_preservation_retry();
                    if error.code == "worktree_head_mismatch" {
                        *mismatch_try.lock().expect("head mismatch slot poisoned") =
                            Some((worktree.clone(), preservation_error.clone()));
                    }
                    if error.code == "worktree_head_mismatch"
                        && store
                            .get_task(&candidate.task_id)
                            .ok()
                            .flatten()
                            .is_some_and(|task| task.finalized_at.is_some())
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
                    let task = store
                        .get_task(&candidate.task_id)
                        .map_err(|error| error.to_string())?
                        .ok_or("missing task row for preservation")?;
                    let value: Value =
                        serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
                            .map_err(|error| error.to_string())?;
                    if work_item_releases_untracked(store.as_ref(), &candidate.task_id) {
                        crate::worktree::unregistered_checkout_files(
                            &candidate,
                            worktree,
                            value["tipSha"].as_str(),
                            &leftovers_output_dir(Some(&task), worktree),
                            crate::worktree::UnregisteredCheckoutAction::Discard,
                        )
                        .map(|paths| log_removed_checkout_files(&candidate.task_id, &paths))
                    } else {
                        crate::worktree::preserve_unregistered_checkout(
                            &candidate,
                            worktree,
                            value["tipSha"].as_str(),
                            &leftovers_output_dir(Some(&task), worktree),
                        )
                    }
                })();
                if let Err(error) = preservation {
                    log_disk_truth_refusal(
                        &candidate,
                        Some(&candidate.task_id),
                        "preservation",
                        &format!("unregistered checkout retained: {error}"),
                        now,
                    );
                    health_store_snapshot
                        .lock()
                        .expect("health snapshot poisoned")
                        .worktree_retention_notices
                        .insert(candidate.task_id.clone(), error);
                    drop(teardown_guard);
                    return;
                }
            } else if !finalized_husk {
                preservation_failure = Some(
                    "branch or repository identity was unavailable; no branch was guessed"
                        .to_string(),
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
            let mut throttle = reclaim_stop_log_throttle()
                .lock()
                .expect("reclaim stop log poisoned");
            throttle.clear(&candidate.path.to_string_lossy());
            if let Some(worktree) = bound.as_ref() {
                throttle.clear(&worktree.path);
            }
        }
        if !result.removed {
            let error = result
                .error
                .as_deref()
                .unwrap_or("directory cleanup failed");
            if !crate::worktree::is_operator_lock_refusal(error) {
                log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "cleanup", error, now);
            }
        }
        drop(teardown_guard);
    }
}
