//! What the store says about a worker that waits for work it handed off.

use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;

/// Resolve a worker by durable task ID, not the session that opened its item.
/// `None` means leave the notice pending: do not start a run, stamp delivery,
/// or immediately retry. Recheck before transport admission and after revival.
pub fn worker_delivery_session(store: &AlfonsoCoreStore, task_id: &str) -> Option<String> {
    let task = store.get_task(task_id).ok().flatten()?;
    let session = task
        .session_id
        .as_deref()
        .filter(|session| !session.is_empty())?;
    if task.finalized_at.is_some()
        || !matches!(
            task.task_state.as_deref().unwrap_or(&task.status_snapshot),
            "running" | "starting"
        )
        || store.is_task_paused(task_id).unwrap_or(true)
        || crate::work_run_state::broca_context_overflow_stop(&task).is_some()
    {
        return None;
    }
    if crate::work_run_state::broca_context_revival(task.progress_json.as_deref())
        .is_some_and(|revival| revival.delivery_pending || revival.new_session != session)
    {
        return None;
    }
    task.session_id
}

pub fn holds_stall_reminders(store: &AlfonsoCoreStore, task_id: &str, now: i64) -> bool {
    store
        .awaited_work_holds_reminders(task_id, now)
        .unwrap_or(true)
}

/// Returns the ended run's idle clock so the inbox can start a turn carrying a
/// late awaited result. This also applies after `submit_result`: completion can
/// handle results that have landed, but it cannot deliver an inbox item.
pub(crate) fn idle_result_turn_since(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> Option<i64> {
    if task.task_state.as_deref() != Some("running") || task.finalized_at.is_some() {
        return None;
    }
    let state = crate::work_run_state::parse_llm_runner_run_state(task);
    let ended = state.current_ended_run()?;
    if state.holds_ended_run() {
        return None;
    }
    Some(ended.since_ms)
}
