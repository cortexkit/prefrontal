//! Whether a Model Runner mason may take later input before its plan is confirmed.

use super::*;

pub(super) fn has_confirmed_plan(state: &LlmRunnerRunState) -> bool {
    state
        .plan
        .as_ref()
        .and_then(|plan| plan.baseline.as_ref())
        .is_some_and(Value::is_object)
}

/// A prepared request is not proof that Model Runner admitted its plan. Refuse
/// later input until the run state holds the session baseline Model Runner
/// returned for the first send (`plan.baseline`), which records the plan the run
/// loaded; otherwise a failed first send could start a tool-less worker on a nudge.
pub fn mason_plan_wake_refusal(
    task: &ManagerTaskRecord,
    work_item_id: Option<&str>,
) -> Option<String> {
    let state = parse_run_state(task);
    if !prefrontal_core::manager::WorkerSubstrate::parse(task.substrate.as_deref())
        .is_some_and(|substrate| substrate.is_llm_runner())
        || !worker_send_is_mason(task, &Value::Null, &state)
        || has_confirmed_plan(&state)
    {
        return None;
    }
    let cause = task
        .last_error
        .as_deref()
        .or_else(|| {
            state
                .last_send_refusal
                .as_ref()
                .filter(|refusal| {
                    state.mason_initial_send_id.as_deref() == Some(refusal.send_id.as_str())
                        || state
                            .plan
                            .as_ref()
                            .is_some_and(|plan| plan.send_id == refusal.send_id)
                        || refusal
                            .send_id
                            .strip_prefix("initial-prompt-")
                            .is_some_and(|id| {
                                id == task.background_task_id
                                    || id.strip_suffix("-replan")
                                        == Some(task.background_task_id.as_str())
                            })
                })
                .map(|refusal| refusal.reason.as_str())
        })
        .or(task.terminal_reason.as_deref())
        .unwrap_or("plan_baseline_unconfirmed");
    let execution_id = &task.background_task_id;
    let reference = crate::worktree::reclaimed_delivery_ref(execution_id);
    let retry = work_item_id
        .map(|id| format!("work(action=\"run\", id=\"{id}\", base=\"{reference}\")"))
        .unwrap_or_else(|| format!("launch a replacement with base=\"{reference}\""));
    let recovery = format!(
        "Owner cancellation makes a retry start fresh; a retry without a base does NOT carry earlier commits. \
         Cleanup preserves authored work at {reference} when available. After cleanup, in the task's repository \
         check `git rev-parse --verify {reference}^{{commit}}`; if it resolves, reuse the preserved files with {retry}. \
         The preserved tip becomes the new review base, so earlier commits still need separate review/adoption. \
         If the ref does not resolve, recover the retained checkout/branch before retrying; do not assume the work was carried."
    );
    if task.task_state.as_deref().unwrap_or(&task.status_snapshot) == "running" {
        return Some(format!(
            "plan_unavailable: {cause}. Prefrontal has no confirmed loaded plan for this worker, so a prompt can't reach it. \
             Recovery can repair the record only if Broca proves the first send landed and its plan loaded. \
             If recovery cannot confirm it, cancel with work(action=\"cancel\", id=\"{execution_id}\"). {recovery}"
        ));
    }
    Some(format!(
        "plan_unavailable: {cause}; the Mason has no confirmed loaded fetch plan. {recovery}"
    ))
}
