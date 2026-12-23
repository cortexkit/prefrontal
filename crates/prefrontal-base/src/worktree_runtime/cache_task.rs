use crate::task_lifecycle::work_recovery_items::broca_quota_observation;
use prefrontal_core::manager::{ManagerTaskRecord, ManagerTaskStore};
use prefrontal_core_store::AlfonsoCoreStore;

pub fn terminal_cache_task(
    store: &AlfonsoCoreStore,
    task_id: &str,
    needs_retention: impl FnOnce(&ManagerTaskRecord) -> bool,
) -> Option<ManagerTaskRecord> {
    let task = store.worktree_cache_task(task_id).ok().flatten()?;
    if task.finalized_at.is_none()
        && task.terminal_reason.as_deref() != Some("cancelled")
        && task.public_state_token() != "interrupt"
        && broca_quota_observation(&task).is_some_and(|record| record["run"].is_string())
        && needs_retention(&task)
    {
        // Retention compares the quota observation's run ID with the runner's latest run ID.
        // Use the full record, not run data from one read with task metadata from another.
        return store.get_task(task_id).ok().flatten();
    }
    Some(task)
}
