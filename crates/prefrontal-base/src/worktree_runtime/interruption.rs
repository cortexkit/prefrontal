use crate::worktree::{
    branch_head_sha, reclaimed_delivery_ref, repository_ref_sha, task_checkout::parse_worktree,
};
use prefrontal_core::manager::{task_record::ManagerTaskRecord, ManagerTaskStore};
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::Value;

const RETRY_PRESERVATION: &str = "interruptedRetryPreservation";

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct InterruptedRetryPreservation {
    started_at: Option<i64>,
    ended_at: i64,
    recorded_at: i64,
    tip: String,
}

fn interruption_end(task: &ManagerTaskRecord) -> Option<i64> {
    if task.public_state_token() == "interrupt"
        && task.finalized_at.is_none()
        && task.terminal_reason.as_deref() != Some("cancelled")
    {
        task.completed_at
    } else {
        None
    }
}

/// Called after writing the retry's ref, while the task's worktree operation slot is held.
pub fn record_interrupted_retry_preservation(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    tip: &str,
    recorded_at: i64,
) {
    let Some(ended_at) = interruption_end(task).filter(|end| recorded_at > *end) else {
        return;
    };
    let Some(Value::Object(mut worktree)) = task
        .worktree_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    else {
        return;
    };
    let marker = InterruptedRetryPreservation {
        started_at: task.started_at,
        ended_at,
        recorded_at,
        tip: tip.to_owned(),
    };
    worktree.insert(RETRY_PRESERVATION.into(), serde_json::json!(marker));
    // Best effort: without this marker the checkout simply stays for the usual
    // interrupted-checkout retention, instead of being released early once a
    // retry carries its tip.
    let _ = store.set_worktree(
        &task.background_task_id,
        &Value::Object(worktree).to_string(),
        task.worktree_version,
        recorded_at,
    );
}

/// Only this run's preserved tip or a retry that started from it releases retention early.
pub fn interrupted_attempt_carried(store: &AlfonsoCoreStore, task: &ManagerTaskRecord) -> bool {
    let Some(ended_at) = interruption_end(task) else {
        return false;
    };
    let task_id = &task.background_task_id;
    // Preservation can write after the reclaim pass read its task snapshot.
    let Ok(Some(current)) = store.worktree_cache_task(task_id) else {
        return false;
    };
    if current.started_at != task.started_at || interruption_end(&current) != Some(ended_at) {
        return false;
    }
    let Some(worktree) = parse_worktree(&current) else {
        return false;
    };
    let Some(tip) = branch_head_sha(&worktree.repo_root, &worktree.branch) else {
        return false;
    };
    let marker_matches = current
        .worktree_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|raw| {
            InterruptedRetryPreservation::deserialize(&raw[RETRY_PRESERVATION]).is_ok_and(|mark| {
                mark.started_at == current.started_at
                    && mark.ended_at == ended_at
                    && mark.recorded_at > ended_at
                    && mark.tip == tip
            })
        });
    if marker_matches
        && repository_ref_sha(&worktree.repo_root, &reclaimed_delivery_ref(task_id))
            .is_ok_and(|saved| saved == tip)
    {
        return true;
    }

    let Ok(Some(item_id)) = store.work_item_for_execution(task_id) else {
        return false;
    };
    let Ok(executions) = store.executions(&item_id) else {
        return false;
    };
    let Some(previous_index) = executions.iter().position(|id| id == task_id) else {
        return false;
    };
    executions.iter().skip(previous_index + 1).any(|id| {
        store.get_task(id).ok().flatten().is_some_and(|retry| {
            retry.started_at.is_some_and(|start| start > ended_at)
                && parse_worktree(&retry).is_some_and(|retry_tree| retry_tree.checkout_sha() == tip)
        })
    })
}
