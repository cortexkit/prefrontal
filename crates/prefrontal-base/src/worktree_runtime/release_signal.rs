type WorktreeOpReleaseWaiters =
    std::collections::HashMap<String, Vec<tokio::sync::oneshot::Sender<()>>>;

fn worktree_op_release_waiters() -> &'static std::sync::Mutex<WorktreeOpReleaseWaiters> {
    static WAITERS: std::sync::OnceLock<std::sync::Mutex<WorktreeOpReleaseWaiters>> =
        std::sync::OnceLock::new();
    WAITERS.get_or_init(Default::default)
}

/// Subscribe to notifications when this task's worktree-operation slot is released.
pub fn worktree_op_release_signal_for_test(task_id: &str) -> tokio::sync::oneshot::Receiver<()> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    worktree_op_release_waiters()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(task_id.to_string())
        .or_default()
        .push(sender);
    receiver
}

pub fn notify_worktree_op_release_for_test(task_id: &str) {
    if let Some(waiters) = worktree_op_release_waiters()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(task_id)
    {
        for waiter in waiters {
            let _ = waiter.send(());
        }
    }
}
