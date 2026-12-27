//! Checkout reclaim and removal log throttles.

use super::preserve::listed_leftover_paths;
use crate::clock::now_ms;
use crate::worktree_runtime::service_items::worktree_cleanup_value;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex;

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
pub fn reclaim_stop_log_throttle() -> &'static Mutex<crate::worktree::TeardownRefusalLogThrottle> {
    static THROTTLE: std::sync::OnceLock<Mutex<crate::worktree::TeardownRefusalLogThrottle>> =
        std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("worktree.reclaim_stop_log", &THROTTLE)
}

pub fn note_scheduled_cleanup_deferral(path: &str, refusal: Option<&Mutex<String>>, reason: &str) {
    if let Some(refusal) = refusal {
        *refusal.lock().unwrap() = reason.into();
    }
    log_reclaim_stop(
        path,
        reason,
        &format!("[{PREFRONTAL_MODULE_ID}] INFO: worktree cleanup deferred path={path}: {reason}"),
    );
}

/// Log one stop of an admitted reclaim: the first time in this process, again when `reason`
/// changes, and otherwise at most hourly with the number of identical stops left unlogged.
pub fn log_reclaim_stop(worktree_path: &str, reason: &str, line: &str) {
    log_reclaim_stop_at(worktree_path, reason, line, now_ms());
}

pub fn log_kept_worktree_head_mismatch(worktree_path: &str, message: &str) {
    static LOGGED: std::sync::OnceLock<Mutex<HashSet<String>>> = std::sync::OnceLock::new();
    if prefrontal_core::held_memory::once("worktree.head_mismatch_log", &LOGGED)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(worktree_path.to_string())
    {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: finalized worktree kept for {worktree_path}: {message}"
        );
    }
}

pub(crate) fn log_worktree_operation_in_progress_once(worktree_path: &str) {
    static LOGGED: std::sync::OnceLock<Mutex<HashSet<String>>> = std::sync::OnceLock::new();
    if prefrontal_core::held_memory::once("worktree.git_operation_log", &LOGGED)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(worktree_path.to_string())
    {
        emit_reclaim_stop_log(format!(
            "[{PREFRONTAL_MODULE_ID}] WARN: finalized worktree removal deferred for {worktree_path}: Git operation in progress; reclaim will retry"
        ));
    }
}

pub(crate) fn log_reclaim_stop_at(worktree_path: &str, reason: &str, line: &str, now: i64) {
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
pub fn log_changeable_worktree_reclaim_refusal(path: &Path, task_id: Option<&str>, reason: &str) {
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

/// Log each enumeration diagnostic as a deferred reclaim for its path.
pub fn log_reclaim_sweep_diagnostics(
    diagnostics: Vec<crate::disk_truth::DiskTruthDiagnostic>,
    now: i64,
) {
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

pub fn log_disk_truth_refusal(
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
pub(crate) fn log_worktree_reclaim_settled(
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

pub fn log_removed_checkout_files(task_id: &str, paths: &[String]) {
    if paths.is_empty() {
        return;
    }
    let mut directories = std::collections::BTreeMap::<String, usize>::new();
    for path in paths {
        let directory = Path::new(path)
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(|parent| format!("{}/", parent.display()))
            .unwrap_or_else(|| "(checkout root)".into());
        *directories.entry(directory).or_default() += 1;
    }
    let groups = directories
        .into_iter()
        .map(|(directory, count)| format!("{directory} ({count} paths)"))
        .collect::<Vec<_>>();
    let line = format!(
        "[{PREFRONTAL_MODULE_ID}] INFO: removing uncommitted files of released task {task_id}: {}",
        listed_leftover_paths(&groups)
    );
    eprintln!("{line}");
    #[cfg(any(test, feature = "test-support"))]
    WORKTREE_REMOVED_CHECKOUT_FILES_LOGS
        .lock()
        .unwrap()
        .push(line);
}

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_REMOVED_CHECKOUT_FILES_LOGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_ADMISSION_LOGS: std::sync::Mutex<Vec<String>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_RECLAIM_SETTLEMENT_LOGS: std::sync::Mutex<Vec<String>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_RECLAIM_DEFERRED_LOGS: std::sync::Mutex<Vec<String>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_RECLAIM_STOP_LOGS: std::sync::Mutex<Vec<String>> =
    std::sync::Mutex::new(Vec::new());

pub fn log_worktree_reclaim_admission(message: String) {
    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: {message}");
    #[cfg(any(test, feature = "test-support"))]
    WORKTREE_ADMISSION_LOGS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(message);
}

pub fn log_row_driven_reclaim_admission(
    task: &ManagerTaskRecord,
    worktree: &crate::worktree::TaskWorktree,
    now_ms: i64,
) {
    let task_state_read = task
        .task_state
        .as_deref()
        .unwrap_or(task.status_snapshot.as_str());
    let effective_anchor_ms = task.completed_at.unwrap_or(0).max(task.time_updated);
    log_worktree_reclaim_admission(format!(
"worktree reclaim admitted path={} task_id={} leg=row-driven task_state_read={} window_applied=finalize-owned-cleanup anchor_completed_at_ms={} anchor_time_updated_ms={} anchor_effective_ms={} anchor_now_ms={} store_checked=true",
worktree.path,
task.background_task_id,
task_state_read,
task.completed_at
    .map(|value| value.to_string())
    .unwrap_or_else(|| "absent".to_string()),
task.time_updated,
effective_anchor_ms,
now_ms,
    ));
}

impl super::Checkouts {
    /// Persist the log claim so repeated readiness checks and process restarts
    /// cannot print the same task's refused input list again.
    pub fn claim_hydration_refusal_log(&self, task_id: &str) -> bool {
        self.claim_worktree_warning_log(task_id, "internalDocInputRefusalLogged")
    }

    pub(crate) fn claim_worktree_warning_log(&self, task_id: &str, key: &str) -> bool {
        for _ in 0..3 {
            let Ok(Some(task)) = self.store.get_task(task_id) else {
                return false;
            };
            let mut progress = task
                .progress_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .filter(Value::is_object)
                .unwrap_or_else(|| json!({}));
            if progress[key] == true {
                return false;
            }
            progress[key] = json!(true);
            match self.store.update_task_state(
                task_id,
                &TaskStateUpdate {
                    progress_json: Some(progress.to_string()),
                    ..Default::default()
                },
                task.row_version,
                now_ms(),
            ) {
                Ok(TaskCasOutcome::Applied { .. }) => return true,
                Ok(TaskCasOutcome::Lost) => continue,
                Err(_) => return false,
            }
        }
        false
    }
}
