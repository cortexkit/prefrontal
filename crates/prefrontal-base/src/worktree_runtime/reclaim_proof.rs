//! Extra evidence needed for narrow exceptions to the disk reclaim policy.

use std::time::{Duration, Instant};

use prefrontal_core::manager::ManagerTaskRecord;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;

use crate::task_lifecycle::work_delivery_items::{HostStatusProbe, PromptSessionStatus};
use crate::task_lifecycle::work_settlement_items::run_scoped_finalization_ids;
use crate::worktree::task_checkout::parse_worktree;

const OVERFLOW_NOTICE_GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const STOPPED_PROOF_MAX_AGE: Duration = Duration::from_secs(15);
pub const SPECIAL_RECLAIMS_PER_PASS: usize = 8;

pub fn detached_running(task: &ManagerTaskRecord) -> bool {
    task.task_state.as_deref() == Some("detached_running")
}

#[derive(Clone, Copy)]
pub struct StoppedDetached {
    row_version: i64,
    worktree_version: i64,
    observed_at: Instant,
}

impl StoppedDetached {
    pub fn observe(task: &ManagerTaskRecord, status: PromptSessionStatus) -> Option<Self> {
        let gone = status.probe == HostStatusProbe::Gone
            || status.read_error.is_some_and(|error| error.session_gone);
        (detached_running(task) && gone).then(|| Self {
            row_version: task.row_version,
            worktree_version: task.worktree_version,
            observed_at: Instant::now(),
        })
    }

    pub fn still_current(self, task: &ManagerTaskRecord) -> bool {
        self.observed_at.elapsed() <= STOPPED_PROOF_MAX_AGE
            && detached_running(task)
            && self.row_version == task.row_version
            && self.worktree_version == task.worktree_version
    }
}

pub fn overflow_retained(task: &ManagerTaskRecord) -> bool {
    task.terminal_reason.as_deref() == Some("context_overflow_preservation_failed")
        && task.public_state_token() == "error"
}

fn overflow_notice(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
) -> Result<Option<Option<i64>>, String> {
    if !store.execution_has_closed_work_item(&task.background_task_id)? {
        let (_, legacy) = run_scoped_finalization_ids(task);
        if let Some(delivered) = store.completed_effect_settled_at(&legacy)? {
            return Ok(Some(Some(delivered)));
        }
    }
    store
        .worktree_overflow_notice_landing(
            &task.background_task_id,
            task.started_at.unwrap_or(task.time_created),
            &overflow_notice_key(task),
        )
        .map_err(|error| error.to_string())
}

fn overflow_notice_key(task: &ManagerTaskRecord) -> String {
    format!("worktree-overflow-retained-{}", task.background_task_id)
}

pub fn overflow_notice_due(store: &AlfonsoCoreStore, task: &ManagerTaskRecord, now: i64) -> bool {
    overflow_retained(task)
        && overflow_notice(store, task).is_ok_and(|notice| {
            notice
                .flatten()
                .is_some_and(|time| now.saturating_sub(time) >= OVERFLOW_NOTICE_GRACE_MS)
        })
}

pub fn post_missing_overflow_notice(store: &AlfonsoCoreStore, task: &ManagerTaskRecord, now: i64) {
    if !overflow_retained(task) || !matches!(overflow_notice(store, task), Ok(None)) {
        return;
    }
    let (Some(parent), Some(worktree)) = (task.parent_session_id.as_deref(), parse_worktree(task))
    else {
        return;
    };
    let key = overflow_notice_key(task);
    let text = if store.execution_has_closed_work_item(&task.background_task_id) == Ok(true) {
        format!("The work item for {} is closed, but that checkout still holds changes that were never committed. Copy out anything you need. Prefrontal removes the checkout seven days after this notice.", worktree.path)
    } else {
        format!("Worker {} ran out of context, and its work couldn't be carried into a new session. Recover any unsaved files in {}. Once that checkout is clean and at least seven days old, prefrontal removes it but keeps the branch {}.", task.background_task_id, worktree.path, worktree.branch)
    };
    let payload = json!({"target_session_id": parent, "source_task_id": task.background_task_id,
        "worker_run": task.started_at.unwrap_or(task.time_created), "resolve_prompt_context": true,
        "parts": [{"type": "text", "text": text}]});
    crate::inbox::family_f::post(
        store,
        "worktree_retention_notice",
        &key,
        Some(&task.background_task_id),
        parent,
        &payload,
        now,
    );
}

pub fn closed_overflow_reclaim_due(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    now: i64,
) -> bool {
    overflow_retained(task)
        && store.execution_has_closed_work_item(&task.background_task_id) == Ok(true)
        && overflow_notice_due(store, task, now)
}
