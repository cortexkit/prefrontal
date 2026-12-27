//! Scheduled checkout removals and their cleanup records.

use super::log::{
    last_worktree_refusal_log_reason, log_kept_worktree_head_mismatch, log_reclaim_stop,
    reclaim_stop_log_throttle,
};
use super::pool::worktree_path_held_by_live_pool_slot;
use super::preserve::{carry_recorded_worktree_tip, preserve_task_tip_before_branch_deletion};
use super::reclaim::{
    task_is_terminal_for_worktree_reclaim, worktree_retained_for_task, WORKTREE_RECLAIM_INTERVAL_MS,
};
use crate::clock::now_ms;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_runtime::service_items::{
    work_item_releases_untracked, worktree_cleanup_json, worktree_cleanup_requires_validation,
};
use prefrontal_core::manager::store::{ManagerTaskStore, WorktreeCasOutcome, WorktreePoolState};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;
#[cfg(any(test, feature = "test-support"))]
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

pub struct ScheduledWorktreeRemoval {
    pub task_id: String,
    pub wt: crate::worktree::TaskWorktree,
    pub intent_version: i64,
    pub cleanup_run: ManagerTaskRecord,
    pub delete_branch: bool,
    pub validate_integration: bool,
    pub reason: &'static str,
    pub resume_branch_cleanup: bool,
}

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
pub fn cleanup_slot_busy() -> bool {
    worktree_removal_permits().available_permits() == 0
}

/// The process-wide removal slots behind `WORKTREE_REMOVAL_CONCURRENCY`.
pub fn worktree_removal_permits() -> Arc<tokio::sync::Semaphore> {
    static PERMITS: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    Arc::clone(
        PERMITS.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(WORKTREE_REMOVAL_CONCURRENCY))),
    )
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
pub fn read_scheduled_worktree_removal(
    store_try: &AlfonsoCoreStore,
    task_id_try: &str,
    wt_try: &crate::worktree::TaskWorktree,
    cleanup_run: &ManagerTaskRecord,
) -> Option<(ManagerTaskRecord, crate::worktree::TaskWorktree)> {
    // Cache disposal can acquire the task's operation guard before
    // removal, changing its stored version without starting a new run.
    // Read the latest version under that same guard only while the
    // worker run, lifecycle row and checkout identity still match.
    let fresh = store_try.get_task(&task_id_try).ok().flatten()?;
    if worktree_retained_for_task(store_try, &fresh, now_ms()) {
        return None;
    }
    if store_try.is_closed_older_execution(task_id_try).ok()?
        && store_try.closed_execution_stop_confirmed(task_id_try) != Ok(true)
    {
        return None;
    }
    let current_worktree = parse_worktree(&fresh)?;
    if !scheduled_worktree_removal_matches(
        &fresh,
        cleanup_run,
        &current_worktree,
        wt_try,
        work_item_releases_untracked(store_try, task_id_try),
    ) {
        return None;
    }

    Some((fresh, current_worktree))
}

fn scheduled_worktree_removal_matches(
    fresh: &ManagerTaskRecord,
    cleanup_run: &ManagerTaskRecord,
    current_worktree: &crate::worktree::TaskWorktree,
    expected: &crate::worktree::TaskWorktree,
    release_untracked: bool,
) -> bool {
    (release_untracked
        || crate::internal_docs::reclaim_hold(fresh.worktree_json.as_deref()).is_none())
        && fresh.started_at == cleanup_run.started_at
        && fresh.row_version == cleanup_run.row_version
        && fresh.finalized_at == cleanup_run.finalized_at
        && task_is_terminal_for_worktree_reclaim(fresh)
        && current_worktree.path == expected.path
        && current_worktree.branch == expected.branch
        && current_worktree.base_sha == expected.base_sha
        && current_worktree.repo_root == expected.repo_root
}

pub fn persist_scheduled_worktree_removal_result(
    store_try: &AlfonsoCoreStore,
    run: &ScheduledWorktreeRemoval,
    filesystem_only: bool,
    cleanup_version: i64,
    res: crate::worktree::WorktreeRemovalResult,
    mark_removal_failed: &impl Fn(),
) -> bool {
    let ScheduledWorktreeRemoval {
        task_id: task_id_try,
        wt: wt_try,
        delete_branch,
        validate_integration,
        reason,
        ..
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

/// Pool adoption transfers the path to the task row atomically with consuming the slot. Until
/// then, non-consumed slots own their checkouts; afterward any unfinalized task still vetoes removal.
fn finalized_mismatched_checkout_in_use(
    store: &AlfonsoCoreStore,
    task_id: &str,
    worktree: &crate::worktree::TaskWorktree,
    task_owners: &crate::worktree_runtime::checkout_owners::CheckoutTaskOwners,
) -> Result<bool, String> {
    if worktree_path_held_by_live_pool_slot(store, worktree) {
        return Ok(true);
    }
    let canonical = std::fs::canonicalize(&worktree.path).map_err(|error| error.to_string())?;
    // A retained task pointer may use an alias even though pool slots are recorded by their
    // original path. Consumed rows no longer own a checkout; the adopting task does.
    for slot in store
        .list_worktree_pool_slots(None)
        .map_err(|error| error.to_string())?
    {
        if slot.state == WorktreePoolState::Consumed {
            continue;
        }
        match std::fs::canonicalize(&slot.path) {
            Ok(path) if path == canonical => return Ok(true),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.to_string()),
        }
    }
    task_owners.in_use(store, task_id, &worktree.path, &canonical)
}

pub fn keep_finalized_mismatched_checkout(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    worktree: &crate::worktree::TaskWorktree,
    expected_worktree_version: i64,
    task_owners: &crate::worktree_runtime::checkout_owners::CheckoutTaskOwners,
) -> Option<String> {
    if task.finalized_at.is_none() {
        return None;
    }
    // A directory without its own Git link is reclaimed filesystem-only, and running Git
    // there would search its parent folders for some other repository.
    if !std::path::Path::new(&worktree.path).join(".git").exists() {
        return None;
    }
    let refusal =
        crate::worktree::require_worktree_branch_ready(worktree, "finalize the task worktree")
            .err()?;
    if refusal.code != "worktree_head_mismatch"
        || !finalized_mismatched_checkout_in_use(
            store,
            &task.background_task_id,
            worktree,
            task_owners,
        )
        .unwrap_or(true)
    {
        return None;
    }
    let message = refusal.to_string();
    log_kept_worktree_head_mismatch(&worktree.path, &message);
    persist_worktree_cleanup_result(
        store,
        &task.background_task_id,
        worktree,
        expected_worktree_version,
        Some(&message),
        Some(&message),
        worktree_cleanup_requires_validation(task),
        now_ms(),
    );
    Some(message)
}

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_CAS_INTERFERENCE: Mutex<std::collections::BTreeMap<String, usize>> =
    Mutex::new(std::collections::BTreeMap::new());

/// Test-only race injection: advance the worktree version immediately before a caller's write.
/// Production builds compile this helper to a no-op, while focused tests can force a real Lost
/// outcome without relying on scheduler timing.
pub fn maybe_interfere_worktree_cas(_store: &AlfonsoCoreStore, _task_id: &str) {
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
    } {
        if let Ok(Some(task)) = _store.get_task(_task_id) {
            if let Some(worktree_json) = task.worktree_json.as_deref() {
                let _ =
                    _store.set_worktree(_task_id, worktree_json, task.worktree_version, now_ms());
            }
        }
    }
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
            crate::worktree_runtime::cache_diagnostics::record(
                task_id,
                Path::new(&worktree.path),
                "cleanup_intent",
                "cleanup_cas_lost",
                "cleanup intent yielded to a newer version",
            );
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
            crate::worktree_runtime::cache_diagnostics::record(
                task_id,
                Path::new(&worktree.path),
                "cleanup_result",
                "cleanup_cas_lost",
                "cleanup result yielded to a newer version",
            );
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

/// Disk-leg removals that are queued or running, keyed by task id and checkout path.
fn queued_disk_removals() -> &'static Mutex<HashSet<(String, PathBuf)>> {
    static QUEUED: std::sync::OnceLock<Mutex<HashSet<(String, PathBuf)>>> =
        std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("worktree.queued_removals", &QUEUED)
}

/// A checkout's place in the disk-leg removal queue. Removals wait for one of the
/// `WORKTREE_REMOVAL_CONCURRENCY` slots, so on a backlog a removal queued by one pass can still
/// be waiting when the next pass runs; that pass must not queue a second removal of the same
/// checkout. Dropping the value, when its removal finishes or the pass skips the checkout,
/// frees the place.
pub struct QueuedDiskRemoval {
    key: (String, PathBuf),
}

impl QueuedDiskRemoval {
    /// None when a removal of this checkout is already queued or running.
    pub fn claim(candidate: &crate::disk_truth::DiskTruthCandidate) -> Option<Self> {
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

fn is_missing_worktree_git_failure(code: &str, error: &str) -> bool {
    let lower = error.to_ascii_lowercase();
    lower.contains("not a working tree")
        || (matches!(code, "worktree_uninspectable" | "worktree_cleanup")
            && lower.contains("not a git repository"))
}

/// A terminal row may cross the husk boundary only after the cleanup git operation has reported
/// missing worktree metadata. The task-id/path match and the absent `.git` entry make this a
/// hollow-directory verdict rather than a generic filesystem fallback.
pub fn reclaim_husk_after_git_failure(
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
    let kept_tip = if delete_branch {
        preserve_task_tip_before_branch_deletion(
            store,
            task_id,
            worktree,
            expected_worktree_version,
            false,
            now_ms(),
        )
        .map_err(|error| eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: husk branch retained: {error}"))
        .ok()
        .flatten()
    } else {
        None
    };
    Some(crate::worktree::reclaim_husk_worktree_after_teardown(
        worktree,
        task_id,
        kept_tip.as_deref(),
    ))
}

/// Test seam: the detached removal tasks started for each task a test asked to watch, both by
/// finalized cleanup (`schedule_worktree_removal_at`) and by the disk-truth reclaim pass.
/// Removal runs git and filesystem work in the background after the
/// scheduling call returns, so a test that polls the task row for a fixed number of
/// iterations races that work and fails whenever the machine is slow. Awaiting the removal
/// task itself waits for its real outcome, however long it takes, without a time bound.
#[cfg(any(test, feature = "test-support"))]
type WatchedWorktreeRemovals = HashMap<String, Vec<tokio::task::JoinHandle<()>>>;
#[cfg(any(test, feature = "test-support"))]
static WATCHED_WORKTREE_REMOVALS: std::sync::LazyLock<Mutex<WatchedWorktreeRemovals>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// Start collecting the removal tasks scheduled for `task_id` from now on.
#[cfg(any(test, feature = "test-support"))]
pub fn watch_worktree_removals_for_test(task_id: &str) {
    WATCHED_WORKTREE_REMOVALS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(task_id.to_string(), Vec::new());
}

/// Keep a scheduled removal task's handle when a test watches its task; otherwise it stays
/// detached, exactly as in production.
#[cfg(any(test, feature = "test-support"))]
pub fn record_scheduled_worktree_removal(task_id: &str, removal: tokio::task::JoinHandle<()>) {
    if let Some(removals) = WATCHED_WORKTREE_REMOVALS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get_mut(task_id)
    {
        removals.push(removal);
    }
}

/// Stop watching `task_id`, wait for every removal task scheduled for it since
/// `watch_worktree_removals_for_test`, and return how many there were. A removal task that
/// panicked fails the calling test.
#[cfg(any(test, feature = "test-support"))]
pub async fn join_watched_worktree_removals_for_test(task_id: &str) -> usize {
    let removals = WATCHED_WORKTREE_REMOVALS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(task_id)
        .unwrap_or_default();
    let count = removals.len();
    for removal in removals {
        removal
            .await
            .expect("scheduled worktree removal task failed");
    }
    count
}
