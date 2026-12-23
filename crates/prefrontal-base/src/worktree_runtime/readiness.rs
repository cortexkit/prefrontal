/// Whether readiness prepares a new start or continues an admitted execution.
#[derive(Clone, Copy)]
pub enum WorktreeReadinessMode {
    NewStart,
    ExistingWorker,
}

pub const CHECKOUT_REMOVED: &str = "worktree_checkout_removed";

pub fn checkout_removed_detail(task_id: &str, error: impl std::fmt::Display) -> String {
    format!("{CHECKOUT_REMOVED}: This worker's checkout was removed and couldn't be recreated ({error}). To continue its saved work, use work(action=\"run\", id=<work item id>, continue_from={task_id:?}); otherwise start a fresh run.")
}

pub fn worktree_readiness_error(reason: String) -> crate::op_error::ManagerOpError {
    if let Some(message) = reason
        .strip_prefix(CHECKOUT_REMOVED)
        .and_then(|rest| rest.strip_prefix(": "))
    {
        return crate::op_error::ManagerOpError {
            code: CHECKOUT_REMOVED,
            message: message.to_owned(),
        };
    }
    crate::op_error::ManagerOpError {
        code: "worktree_not_ready",
        message: format!("Worktree is not ready: {reason}"),
    }
}
