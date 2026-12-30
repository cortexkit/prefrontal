//! Scheduled checkout removals and their cleanup records.

use super::host::CheckoutHost;
use super::log::{
    last_worktree_refusal_log_reason, log_kept_worktree_head_mismatch, log_reclaim_stop,
    reclaim_stop_log_throttle,
};
use super::pool::worktree_path_held_by_live_pool_slot;
use super::preserve::{
    carry_recorded_worktree_tip, preserve_task_tip_before_branch_deletion, KeptLeftovers,
};
use super::reclaim::{
    task_is_terminal_for_worktree_reclaim, worktree_retained_for_task, WORKTREE_RECLAIM_INTERVAL_MS,
};
use super::Checkouts;
use crate::clock::now_ms;
use crate::op_error::ManagerOpError;
use crate::projects_consumer::ProjectsConsumer;
use crate::task_lifecycle::work_settlement_items::run_scoped_finalization_ids;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_reclaim::git_free_reclaim_candidate;
use crate::worktree_runtime::service_items::{
    abort_intent_allows_cancel_cleanup, leftovers_output_dir, work_item_releases_untracked,
    worktree_cleanup_completed, worktree_cleanup_json, worktree_cleanup_requires_validation,
    worktree_cleanup_started, worktree_cleanup_value,
};
use crate::worktree_runtime::timing as worktree_timing;
use prefrontal_core::effects::{store::EffectStore, types::EffectIntent};
use prefrontal_core::manager::store::{
    ManagerTaskStore, WorktreeCasOutcome, WorktreePoolState, WorktreeReclaimCandidate,
};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
#[cfg(any(test, feature = "test-support"))]
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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

impl Checkouts {
    fn cancel_abort_intent_ids(
        &self,
        host: &impl CheckoutHost,
        task: &ManagerTaskRecord,
    ) -> Result<Vec<String>, ManagerOpError> {
        if task
            .session_id
            .as_deref()
            .is_some_and(|session| !session.is_empty())
        {
            return Ok(vec![run_scoped_finalization_ids(task).0]);
        }
        Ok(host
            .completed_create_session_id(&task.background_task_id)?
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

    /// Schedule destructive cancel cleanup only after every runner abort is known settled. An empty
    /// intent list means the task never started and therefore has no worker that can race teardown.
    pub fn schedule_finalized_cancel_worktree_cleanup(
        &self,
        host: &(impl CheckoutHost + Clone + 'static),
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
            None => match self.cancel_abort_intent_ids(host, &task) {
                Ok(ids) => ids,
                Err(_) => return false,
            },
        };
        if !abort_intent_ids.is_empty()
            && !self.cancel_abort_intents_allow_cleanup(&abort_intent_ids)
        {
            return false;
        }
        self.schedule_worktree_removal(
            host,
            task_id,
            worktree,
            task.worktree_version,
            true,
            "discarded",
        );
        true
    }

    pub fn continue_cancel_worktree_cleanup_after_abort(
        &self,
        host: &(impl CheckoutHost + Clone + 'static),
        intent: &EffectIntent,
    ) {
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
            host,
            task_id,
            Some(std::slice::from_ref(&settled.effect_id)),
        );
    }

    /// Remove a finalized/discarded worktree off the async worker pool. The intent and result are
    /// stored in `worktree_json`, allowing the reclaim cadence to retry crashes and partial cleanup.
    pub fn schedule_worktree_removal(
        &self,
        host: &(impl CheckoutHost + Clone + 'static),
        task_id: &str,
        wt: crate::worktree::TaskWorktree,
        expected_worktree_version: i64,
        delete_branch: bool,
        reason: &'static str,
    ) {
        #[cfg(any(test, feature = "test-support"))]
        crate::task_lifecycle::closeout_ordering::scheduled(task_id);
        self.schedule_worktree_removal_at(
            host,
            task_id,
            wt,
            expected_worktree_version,
            delete_branch,
            reason,
            now_ms(),
            false,
        );
    }

    fn schedule_worktree_removal_at(
        &self,
        host: &(impl CheckoutHost + Clone + 'static),
        task_id: &str,
        wt: crate::worktree::TaskWorktree,
        expected_worktree_version: i64,
        delete_branch: bool,
        reason: &'static str,
        now: i64,
        resume_branch_cleanup: bool,
    ) {
        use crate::checkouts::log::{
            log_changeable_worktree_reclaim_refusal, log_row_driven_reclaim_admission,
        };
        use crate::checkouts::pool::reclaim_pool_owner_records;
        use crate::checkouts::reclaim::{settled_merged_ref_for_task, worktree_retained_for_task};
        use crate::checkouts::remove::persist_worktree_cleanup_intent;
        let task = self.store.get_task(task_id).ok().flatten();
        if task
            .as_ref()
            .is_some_and(|task| worktree_retained_for_task(self.store.as_ref(), task, now))
        {
            return;
        }
        let review_grace_ms = self
            .settings
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .review_grace_ms;
        let pool_owners = reclaim_pool_owner_records(
            self.store.as_ref(),
            task_id,
            Path::new(&wt.path),
            now,
            review_grace_ms,
        );
        let retry_attempt = if reason.ends_with("-retry") {
            let settled_ref = settled_merged_ref_for_task(self.store.as_ref(), task_id);
            let Some(attempt) = crate::worktree_runtime::reclaim_retry::Attempt::begin(
                Path::new(&wt.path),
                Some(&wt),
                task_id,
                crate::worktree_runtime::reclaim_retry::task_state(
                    task.as_ref(),
                    settled_ref.as_deref(),
                ),
                settled_ref,
                now,
                crate::worktree_runtime::reclaim_retry::Leg::Finalized,
            ) else {
                return;
            };
            if let Err(refusal) = pool_owners {
                *attempt
                    .refusal_handle()
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = "pool_owner_check_failed".into();
                log_changeable_worktree_reclaim_refusal(
                    Path::new(&wt.path),
                    Some(task_id),
                    &refusal,
                );
                return;
            }
            if let Some(task) = task.as_ref() {
                log_row_driven_reclaim_admission(task, &wt, now);
            }
            Some(attempt)
        } else {
            if pool_owners.is_err() {
                return;
            }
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
        let Some(cleanup_run) = store.get_task(&task_id).ok().flatten() else {
            return;
        };
        self.schedule_terminal_worktree_cache_purge(&task_id);
        self.spawn_worktree_removal(
            host,
            ScheduledWorktreeRemoval {
                task_id,
                wt,
                intent_version,
                cleanup_run,
                delete_branch,
                validate_integration,
                reason,
                resume_branch_cleanup,
            },
            retry_attempt,
            now,
        );
    }

    fn spawn_worktree_removal(
        &self,
        host: &(impl CheckoutHost + Clone + 'static),
        run: ScheduledWorktreeRemoval,
        retry_attempt: Option<crate::worktree_runtime::reclaim_retry::Attempt>,
        now: i64,
    ) {
        use crate::checkouts::log::note_scheduled_cleanup_deferral;
        use crate::checkouts::reclaim::persist_identity_reclaim_refusal;
        #[cfg(any(test, feature = "test-support"))]
        use crate::checkouts::remove::record_scheduled_worktree_removal;
        use crate::checkouts::remove::{
            persist_worktree_cleanup_result, run_bounded_worktree_removal,
            worktree_removal_permits, WORKTREE_BUSY_RETRY_WINDOW_MS,
        };
        // The blocking cleanup worker cannot send the parent wake for a kept worktree through
        // the runtime's dispatch path, so it records the kept-worktree details in `kept_slot`
        // and this async task sends the wake after the worker returns.
        let ScheduledWorktreeRemoval {
            task_id,
            wt,
            intent_version,
            cleanup_run,
            delete_branch,
            validate_integration,
            reason,
            resume_branch_cleanup,
        } = run;
        let ops = self.slots.clone();
        let store = Arc::clone(&self.store);
        let host = host.clone();
        let worktrees = Arc::clone(&self.settings.worktrees);
        let projects = self.projects.clone();
        #[cfg(any(test, feature = "test-support"))]
        let watched_task_id = task_id.clone();
        let removal = tokio::spawn(async move {
            let retry_refusal = Some(
                retry_attempt
                    .as_ref()
                    .map(|attempt| attempt.refusal_handle())
                    .unwrap_or_else(|| Arc::new(Mutex::new(String::new()))),
            );
            let removal_failed = retry_attempt
                .as_ref()
                .map(|attempt| attempt.removal_failed_handle());
            let _retry_attempt = retry_attempt;
            if resume_branch_cleanup || !git_free_reclaim_candidate(Path::new(&wt.path), Some(&wt))
            {
                use crate::execution_binding::RemovalKind;
                let config = worktrees.lock().expect("worktrees poisoned").clone();
                let kind = if crate::worktree_reclaim::git_link_is_broken(Path::new(&wt.path)) {
                    if let Err(refusal) = crate::worktree_reclaim::admit_broken_checkout(
                        &config,
                        &task_id,
                        &wt,
                        Path::new(&wt.path),
                    ) {
                        persist_identity_reclaim_refusal(
                            store.as_ref(),
                            &task_id,
                            &wt,
                            intent_version,
                            &refusal,
                            now_ms(),
                        );
                        return;
                    }
                    RemovalKind::MissingRegistration
                } else if resume_branch_cleanup {
                    RemovalKind::RemainingBranch
                } else {
                    RemovalKind::Checkout
                };
                if let Err(refusal) = crate::execution_binding::verify_removal(
                    projects.load(),
                    Arc::clone(&store),
                    &config,
                    &task_id,
                    &wt,
                    kind,
                )
                .await
                {
                    note_scheduled_cleanup_deferral(
                        &wt.path,
                        retry_refusal.as_deref(),
                        refusal.code,
                    );
                    persist_identity_reclaim_refusal(
                        store.as_ref(),
                        &task_id,
                        &wt,
                        intent_version,
                        &refusal,
                        now_ms(),
                    );
                    return;
                }
            }
            let deadline =
                Instant::now() + Duration::from_millis(WORKTREE_BUSY_RETRY_WINDOW_MS as u64);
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
                let identity_consumer = projects.load();
                let config = worktrees.lock().expect("worktrees poisoned").clone();
                let cleanup_run = cleanup_run.clone();
                // Wait for a removal slot before claiming the task's op slot, so a removal
                // queued behind others never holds its task busy while it waits.
                let attempt = run_bounded_worktree_removal(
                    worktree_removal_permits(),
                    || ops.claim(&task_id, "worktree removal"),
                    move |guard| {
                        let _guard = guard;
                        Self::remove_worktree_held(
                            &store_try,
                            ScheduledWorktreeRemoval {
                                task_id: task_id_try,
                                wt: wt_try,
                                intent_version,
                                cleanup_run,
                                delete_branch,
                                validate_integration,
                                reason,
                                resume_branch_cleanup,
                            },
                            retry_refusal_try,
                            removal_failed_try,
                            kept_try,
                            refused_try,
                            identity_consumer,
                            config,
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
                    let kept = kept_slot
                        .lock()
                        .expect("kept worktree slot poisoned")
                        .take();
                    if let Some(kept) = kept {
                        Self::notify_parent_of_kept_worktree(&host, &task_id, &wt, kept).await;
                    }
                    let refused = refused_slot
                        .lock()
                        .expect("refused worktree slot poisoned")
                        .take();
                    if let Some(error) =
                        refused.filter(|error| !error.starts_with("worktree_head_mismatch:"))
                    {
                        Self::notify_parent_of_cancel_preservation_refusal(
                            &host, &task_id, &wt, &error,
                        )
                        .await;
                    }
                    if let Some(error) = store
                        .get_task(&task_id)
                        .ok()
                        .flatten()
                        .and_then(|task| worktree_cleanup_value(&task, "cleanupError"))
                        .and_then(|value| value.as_str().map(str::to_string))
                    {
                        if error.starts_with("worktree_head_mismatch:") {
                            Self::notify_parent_of_worktree_head_mismatch(
                                &host, &task_id, &wt, &error,
                            )
                            .await;
                        } else if error.starts_with("worktree_operation_in_progress:") {
                            host.post_worktree_retention_notice(&task_id, format!("worktree-git-operation-{task_id}"),
                                format!("Background task {task_id} is finished, but its worktree at {} is in the middle of a Git operation, so prefrontal kept it. Finish or abort that operation (for example `git cherry-pick --abort`), and prefrontal removes the worktree on its next cleanup pass. {error}", wt.path)).await;
                        }
                    }
                    if retry_refusal
                        .as_ref()
                        .is_some_and(|value| value.lock().unwrap().starts_with("live process"))
                    {
                        if let Some((key, text)) =
                            crate::worktree_runtime::activity::live_holder_notice(
                                store.as_ref(),
                                &task_id,
                                &wt.path,
                                now,
                            )
                            .await
                        {
                            host.post_worktree_retention_notice(&task_id, key, text)
                                .await;
                        }
                    }
                    return;
                }
                // Wait only for another core operation to release its slot. No
                // identity or git probes repeat while that operation is active.
                // An actual bridge/validation refusal above ends this attempt.
                if Instant::now() >= deadline {
                    note_scheduled_cleanup_deferral(
                        &wt.path,
                        retry_refusal.as_deref(),
                        "worktree operation slot is busy",
                    );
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
    fn remove_worktree_held(
        store_try: &Arc<AlfonsoCoreStore>,
        run: ScheduledWorktreeRemoval,
        retry_refusal: Option<Arc<Mutex<String>>>,
        removal_failed: Option<Arc<std::sync::atomic::AtomicBool>>,
        kept_try: Arc<Mutex<Option<KeptLeftovers>>>,
        refused_try: Arc<Mutex<Option<String>>>,
        identity_consumer: Arc<dyn ProjectsConsumer>,
        config: crate::worktree::WorktreesConfig,
    ) -> bool {
        use crate::checkouts::log::{
            log_reclaim_stop, log_removed_checkout_files, note_scheduled_cleanup_deferral,
        };
        use crate::checkouts::pool::reclaim_pool_owner_records;
        use crate::checkouts::preserve::{
            preserve_declared_artifacts_before_reclaim, preserve_scheduled_worktree_removal,
        };
        use crate::checkouts::reclaim::persist_identity_reclaim_refusal;
        use crate::checkouts::remove::{
            keep_finalized_mismatched_checkout, persist_scheduled_worktree_removal_result,
            persist_worktree_cleanup_result, read_scheduled_worktree_removal,
            reclaim_husk_after_git_failure,
        };
        let review_grace_ms = config.review_grace_ms;
        let ScheduledWorktreeRemoval {
            task_id: task_id_try,
            wt: wt_try,
            cleanup_run,
            delete_branch,
            validate_integration,
            reason,
            resume_branch_cleanup,
            ..
        } = run;
        let mark_removal_failed = || {
            if let Some(flag) = &removal_failed {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        };
        if store_try.folder_checkout_repair_pending(&task_id_try) != Ok(false) {
            mark_removal_failed();
            return false;
        }
        let Some((fresh, current_worktree)) = read_scheduled_worktree_removal(
            store_try.as_ref(),
            &task_id_try,
            &wt_try,
            &cleanup_run,
        ) else {
            note_scheduled_cleanup_deferral(
                &wt_try.path,
                retry_refusal.as_deref(),
                "task or checkout no longer meets cleanup preconditions",
            );
            return true;
        };
        let intent_version = fresh.worktree_version;
        let wt_try = current_worktree;
        if crate::worktree_runtime::service_items::delivery_capture_reclaim_hold(store_try, &fresh)
            .is_some()
        {
            return true;
        }
        if resume_branch_cleanup && !matches!(Path::new(&wt_try.path).try_exists(), Ok(false)) {
            return false;
        }
        if keep_finalized_mismatched_checkout(
            store_try.as_ref(),
            &fresh,
            &wt_try,
            intent_version,
            &Default::default(),
        )
        .is_some()
        {
            return true;
        }
        if reclaim_pool_owner_records(
            store_try.as_ref(),
            &task_id_try,
            Path::new(&wt_try.path),
            now_ms(),
            review_grace_ms,
        )
        .is_err()
        {
            note_scheduled_cleanup_deferral(
                &wt_try.path,
                retry_refusal.as_deref(),
                "worktree ownership check failed",
            );
            return true;
        }
        let broken = if crate::worktree_reclaim::git_link_is_broken(Path::new(&wt_try.path)) {
            match crate::worktree_reclaim::admit_broken_checkout(
                &config,
                &task_id_try,
                &wt_try,
                Path::new(&wt_try.path),
            ) {
                Ok(candidate) => Some(candidate),
                Err(refusal) => {
                    persist_identity_reclaim_refusal(
                        store_try.as_ref(),
                        &task_id_try,
                        &wt_try,
                        intent_version,
                        &refusal,
                        now_ms(),
                    );
                    return true;
                }
            }
        } else {
            None
        };
        let filesystem_only = !resume_branch_cleanup
            && (broken.is_some()
                || git_free_reclaim_candidate(Path::new(&wt_try.path), Some(&wt_try)));
        if filesystem_only && broken.is_none() {
            if let Err(refusal) = crate::worktree_reclaim::admit_recorded_checkout(
                &config,
                &task_id_try,
                &wt_try,
                Path::new(&wt_try.path),
            ) {
                persist_identity_reclaim_refusal(
                    store_try.as_ref(),
                    &task_id_try,
                    &wt_try,
                    intent_version,
                    &refusal,
                    now_ms(),
                );
                return true;
            }
        }
        if !filesystem_only || broken.is_some() {
            use crate::execution_binding::RemovalKind;
            let kind = if broken.is_some() {
                RemovalKind::MissingRegistration
            } else if resume_branch_cleanup {
                RemovalKind::RemainingBranch
            } else {
                RemovalKind::Checkout
            };
            if let Err(refusal) = crate::execution_binding::verify_removal_sync(
                identity_consumer,
                Arc::clone(store_try),
                &config,
                &task_id_try,
                &wt_try,
                kind,
            ) {
                persist_identity_reclaim_refusal(
                    store_try.as_ref(),
                    &task_id_try,
                    &wt_try,
                    intent_version,
                    &refusal,
                    now_ms(),
                );
                return true;
            }
        }
        // A verification build can still be writing even when no task or bridge
        // holds the checkout. Leave cleanup pending rather than waiting here.
        if crate::worktree_runtime::activity::skip_removal_if_in_use(
            Path::new(&wt_try.path),
            now_ms(),
            retry_refusal.as_deref(),
        ) {
            return true;
        }
        let teardown_guard = match crate::worktree::begin_worktree_teardown(&wt_try.path) {
            Ok(guard) => {
                crate::worktree::teardown_refusal_log_throttle()
                    .lock()
                    .expect("teardown refusal log poisoned")
                    .clear(&wt_try.path);
                guard
            }
            Err(e) => {
                if let Some(refusal) = &retry_refusal {
                    *refusal.lock().unwrap() = e.clone();
                }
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
        if teardown_guard.is_some() && crate::worktree::is_worktree_bridge_alive(&wt_try.path) {
            if let Some(refusal) = &retry_refusal {
                *refusal.lock().unwrap() = "bridge_live".into();
            }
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
        if filesystem_only
            && broken.is_none()
            && !git_free_reclaim_candidate(Path::new(&wt_try.path), Some(&wt_try))
        {
            return false;
        }
        let run = ScheduledWorktreeRemoval {
            task_id: task_id_try.clone(),
            wt: wt_try.clone(),
            intent_version,
            cleanup_run: fresh,
            delete_branch,
            validate_integration,
            reason,
            resume_branch_cleanup,
        };
        let kept = (!filesystem_only).then(|| crate::worktree::KeptCheckout::observe(&wt_try));
        let clean_mismatch = !filesystem_only
            && !resume_branch_cleanup
            && run.cleanup_run.finalized_at.is_some()
            && crate::worktree::clean_mismatched_worktree(&wt_try);
        let Some((mut cleanup_version, kept_tip)) = preserve_scheduled_worktree_removal(
            store_try.as_ref(),
            &run,
            filesystem_only,
            clean_mismatch,
            &retry_refusal,
            &mark_removal_failed,
            &kept_try,
            &refused_try,
        ) else {
            return true;
        };
        if let Some(candidate) = broken.as_ref() {
            let record: Value =
                serde_json::from_str(run.cleanup_run.worktree_json.as_deref().unwrap_or("null"))
                    .unwrap_or(Value::Null);
            let action = if !validate_integration
                || work_item_releases_untracked(store_try.as_ref(), &task_id_try)
            {
                crate::worktree::UnregisteredCheckoutAction::Discard
            } else {
                crate::worktree::UnregisteredCheckoutAction::Preserve
            };
            match crate::worktree::unregistered_checkout_files(
                candidate,
                &wt_try,
                record["tipSha"].as_str(),
                &leftovers_output_dir(Some(&run.cleanup_run), &wt_try),
                action,
            ) {
                Ok(paths) => log_removed_checkout_files(&task_id_try, &paths),
                Err(error) => {
                    mark_removal_failed();
                    persist_worktree_cleanup_result(
                        store_try.as_ref(),
                        &task_id_try,
                        &wt_try,
                        cleanup_version,
                        Some(&error),
                        Some(&error),
                        validate_integration,
                        now_ms(),
                    );
                    return true;
                }
            }
        }
        if reclaim_pool_owner_records(
            store_try.as_ref(),
            &task_id_try,
            Path::new(&wt_try.path),
            now_ms(),
            review_grace_ms,
        )
        .is_err()
        {
            return false;
        }
        if resume_branch_cleanup && !matches!(Path::new(&wt_try.path).try_exists(), Ok(false)) {
            return false;
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::task_lifecycle::closeout_ordering::before_removal(&task_id_try, &wt_try);
        let res = if let Some(candidate) = broken.as_ref() {
            if crate::worktree_reclaim::admit_broken_checkout(
                &config,
                &task_id_try,
                &wt_try,
                Path::new(&wt_try.path),
            )
            .is_err()
            {
                return false;
            }
            crate::worktree::remove_unregistered_task_directory_after_teardown(
                candidate,
                Some(&wt_try.branch),
            )
        } else if filesystem_only {
            if !git_free_reclaim_candidate(Path::new(&wt_try.path), Some(&wt_try)) {
                return false;
            }
            crate::worktree::remove_directory_after_teardown(&wt_try.path, None, None)
        } else {
            let Some(kept) =
                kept.map(|kept| kept.with_branch_tip(kept_tip).with_package_sets(&config))
            else {
                return false;
            };
            if let Err(refusal) = crate::execution_binding::recheck_local(&wt_try) {
                persist_identity_reclaim_refusal(
                    store_try.as_ref(),
                    &task_id_try,
                    &wt_try,
                    cleanup_version,
                    &refusal,
                    now_ms(),
                );
                return true;
            }
            if !resume_branch_cleanup {
                preserve_declared_artifacts_before_reclaim(
                    store_try.as_ref(),
                    &task_id_try,
                    &wt_try,
                );
            }
            if clean_mismatch {
                if keep_finalized_mismatched_checkout(
                    store_try.as_ref(),
                    &run.cleanup_run,
                    &wt_try,
                    cleanup_version,
                    &Default::default(),
                )
                .is_some()
                {
                    return true;
                }
                crate::worktree::remove_clean_mismatched_worktree_after_teardown(
                    &kept,
                    &task_id_try,
                    delete_branch,
                )
            } else {
                crate::worktree::remove_kept_worktree_after_teardown(&kept, delete_branch)
            }
        };
        if !res.removed
            && !filesystem_only
            && !res
                .error
                .as_deref()
                .is_some_and(|error| error.starts_with(crate::worktree::LATE_CARRIED_FILE))
        {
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
            store_try.as_ref(),
            &run,
            filesystem_only,
            cleanup_version,
            res,
            &mark_removal_failed,
        )
    }

    pub async fn retry_finalized_worktree_removals(
        &self,
        host: &(impl CheckoutHost + Clone + 'static),
        now: i64,
        timeout: i64,
        review_grace_ms: i64,
        registrations: Arc<Mutex<crate::worktree_reclaim::RegistrationListings>>,
    ) {
        use crate::checkouts::log::log_changeable_worktree_reclaim_refusal;
        use crate::checkouts::preserve::worktree_preservation_waits_for_owner;
        use crate::checkouts::reclaim::{
            persist_identity_reclaim_refusal, settle_stable_worktree_reclaim_refusal,
            worktree_reclaim_due, worktree_retained_for_task,
        };
        use crate::checkouts::remove::keep_finalized_mismatched_checkout;
        let _step = worktree_timing::Step::enter("worktree_finalized_retries");
        let config = self
            .settings
            .worktrees
            .lock()
            .expect("worktrees poisoned")
            .clone();
        match worktree_timing::measure("worktree_reclaim_rows", || self.store.list_worktree_reclaim_candidates()) {
            Ok(candidates) => {
                let task_owners = Arc::new(crate::worktree_runtime::checkout_owners::CheckoutTaskOwners::default());
                for task in candidates.into_iter().map(WorktreeReclaimCandidate::into_task_record) {
                    if self.store.folder_checkout_repair_pending(&task.background_task_id) != Ok(false) {
                        continue;
                    }
                    if worktree_preservation_waits_for_owner(&self.health, &task.background_task_id) { continue; }
                    if host.worker_is_paused(&task.background_task_id) { continue; }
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
                            self.cancel_abort_intent_ids(host, &task).ok().is_some_and(|ids| {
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
                    let _folder = crate::worktree_runtime::janitor::project_io::enter(&wt.repo_root);
                    // A previous attempt can remove the directory and fail to delete its branch.
                    // Resume Git cleanup in that case, not the filesystem-only cleanup path.
                    let Some(checkout_absent) = crate::worktree_runtime::recreated_checkout::is_gone(&wt.path).await else { continue; };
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
                            Self::notify_parent_of_worktree_head_mismatch(host, &task.background_task_id, &wt, &error).await;
                            continue;
                        }
                        Ok(None) => {}
                        Err(_) => continue,
                    }
                    if !resume_branch_cleanup && !git_free_reclaim_candidate(Path::new(&wt.path), Some(&wt)) {
                        if let Err(refusal) = crate::execution_binding::verify_removal(self.projects.load(), Arc::clone(&self.store), &config, &task.background_task_id, &wt, crate::execution_binding::RemovalKind::Checkout).await {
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
                    self.schedule_worktree_removal_at(
                        host,                        &task.background_task_id,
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
}
