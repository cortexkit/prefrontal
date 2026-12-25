#[macro_export]
macro_rules! worktree_reclaim_admission_log_items {
    () => {

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_ADMISSION_LOGS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_RECLAIM_SETTLEMENT_LOGS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_RECLAIM_DEFERRED_LOGS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
pub static WORKTREE_RECLAIM_STOP_LOGS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

fn log_worktree_reclaim_admission(message: String) {
    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: {message}");
    #[cfg(any(test, feature = "test-support"))]
    WORKTREE_ADMISSION_LOGS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(message);
}

fn log_row_driven_reclaim_admission(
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
    };
}
