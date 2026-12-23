use prefrontal_base::routing_cooldown::{
    routing_refusal_summary, v1_select_refusal, PROVIDER_POLICY_REFUSAL_NO_ROUTE,
    ROUTING_LAUNCH_REFUSED, ROUTING_REFUSAL_STORAGE_NOTICE,
};
use prefrontal_core::manager::{store::ManagerTaskStore, ManagerTaskRecord};

use super::Work;

pub(super) fn operator_evidence(
    work: &Work<'_>,
    launch_key: &str,
    not_before: i64,
) -> Option<String> {
    // Core derives `work run` execution IDs from the item and attempt, not the
    // caller's proposed ID. Read the receipt that includes failed launches.
    let task = work
        .state
        .store
        .operator_launch_receipt(work.session(), launch_key)
        .ok()??;
    if task.time_created < not_before
        || task.parent_tool_call_id.as_deref() != Some(work.key.as_str())
    {
        return None;
    }
    evidence(work, task)
}

pub(super) fn stored_evidence(work: &Work<'_>, task_id: &str) -> Option<String> {
    evidence(work, work.state.store.get_task(task_id).ok()??)
}

fn evidence(work: &Work<'_>, task: ManagerTaskRecord) -> Option<String> {
    if task.parent_session_id.as_deref() != Some(work.session())
        || task.terminal_reason.as_deref() != Some(ROUTING_LAUNCH_REFUSED)
    {
        return None;
    }
    task.last_error
}

pub(super) fn is_route_error(code: &str, detail: &str) -> bool {
    matches!(
        code,
        ROUTING_LAUNCH_REFUSED
            | PROVIDER_POLICY_REFUSAL_NO_ROUTE
            | "broca_route_unavailable"
            | "pinned_route_refused"
            | "provider_requires_runner_pin"
    ) || v1_select_refusal(detail).is_some()
}

pub(super) fn receipt(
    verb: &str,
    item_id: &str,
    evidence: &str,
    policy_refusal: Option<&str>,
    remedy: Option<&str>,
) -> String {
    let summary = match policy_refusal {
        Some(message) => format!("{PROVIDER_POLICY_REFUSAL_NO_ROUTE}: {message}"),
        None => routing_refusal_summary(evidence),
    };
    let mut receipt = format!("{verb} work {item_id}; launch refused: {summary}");
    if let Some(remedy) = remedy {
        receipt.push('\n');
        receipt.push_str(remedy);
    }
    receipt.push('\n');
    receipt.push_str(ROUTING_REFUSAL_STORAGE_NOTICE);
    receipt
}
