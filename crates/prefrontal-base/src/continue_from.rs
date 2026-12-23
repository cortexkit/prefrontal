//! Read-only validation of an explicitly named execution's saved work.

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::DispatchIntentState;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

use crate::op_error::ManagerOpError;
use crate::worktree::{
    reclaimed_delivery_ref, repository_ref_sha, retry_has_saved_work, TaskWorktree,
};

pub const CONTINUE_FROM_REFUSED: &str = "continue_from_refused";
pub const WORKTREE_BUSY: &str = "worktree_busy";
pub const BASE_REFUSAL: &str = "continue_from refused: a continued execution keeps its original review base, so base cannot be set.";
pub const MINT_REFUSAL: &str = "continue_from refused: a new item has no earlier execution to continue; pass the item's id with continue_from.";

fn refused(message: String) -> ManagerOpError {
    ManagerOpError {
        code: CONTINUE_FROM_REFUSED,
        message,
    }
}

pub fn missing_saved_work(execution: &str) -> ManagerOpError {
    refused(format!(
        "continue_from refused: {execution} has no saved work to continue from ({} is missing).",
        reclaimed_delivery_ref(execution)
    ))
}

pub fn worktree_busy(execution: &str) -> ManagerOpError {
    ManagerOpError {
        code: WORKTREE_BUSY,
        message: format!(
            "Another operation is saving or removing the checkout of {execution}, so nothing changed. Try again once it finishes, usually within a minute."
        ),
    }
}

/// Validate a present `continueFrom` before routing, preservation, or item creation.
/// `item_id` must be the stored `wi_` id, not an alias; `work_item_create` requests a new item.
pub fn validate(
    store: &AlfonsoCoreStore,
    item_id: Option<&str>,
    value: &Value,
    base_is_set: bool,
    work_item_create: bool,
) -> Result<String, ManagerOpError> {
    let execution = validate_execution(store, item_id, value, base_is_set, work_item_create)?;
    let saved = execution_worktree(store, execution)?.is_some_and(|worktree| {
        std::path::Path::new(&worktree.path).is_dir()
            || repository_ref_sha(
                &worktree.repo_root,
                &format!("refs/heads/{}", worktree.branch),
            )
            .is_ok()
            || repository_ref_sha(&worktree.repo_root, &reclaimed_delivery_ref(execution)).is_ok()
    });
    if !saved {
        return Err(missing_saved_work(execution));
    }
    Ok(execution.to_owned())
}

/// Check both ownership and the commits or edits that campaign dispatch can preserve.
/// `None` means the execution belongs to the slice, but has no saved work.
pub fn validate_slice<'a>(
    store: &AlfonsoCoreStore,
    item_id: &str,
    value: &'a Value,
    base_is_set: bool,
    claim: impl Fn(&str) -> Option<crate::worktree_runtime::service_items::WorktreeOpGuard>,
) -> Result<Option<&'a str>, ManagerOpError> {
    let execution = validate_execution(store, Some(item_id), value, base_is_set, false)?;
    let _guard = claim(execution).ok_or_else(|| worktree_busy(execution))?;
    Ok(slice_execution_has_saved_work(store, execution)?.then_some(execution))
}

fn slice_execution_has_saved_work(
    store: &AlfonsoCoreStore,
    execution: &str,
) -> Result<bool, ManagerOpError> {
    Ok(execution_worktree(store, execution)?
        .map(|worktree| retry_has_saved_work(&worktree, execution))
        .transpose()
        .map_err(ManagerOpError::invalid)?
        .unwrap_or(false))
}

/// Resolve an implicit campaign continuation without looking across slice re-arms.
pub fn campaign_retry_source(
    store: &AlfonsoCoreStore,
    anchor: &str,
    claim: impl Fn(&str) -> Option<crate::worktree_runtime::service_items::WorktreeOpGuard>,
) -> Result<Option<String>, ManagerOpError> {
    for attempt in store
        .campaign_retry_attempts_through(anchor)
        .map_err(ManagerOpError::store)?
    {
        if attempt.bg_task_id != anchor && attempt.state != DispatchIntentState::Failed {
            break;
        }
        if prefrontal_core_store::dispatch_refused_before_admission(
            attempt.failure_reason.as_deref(),
        ) {
            continue;
        }
        let _guard =
            claim(&attempt.bg_task_id).ok_or_else(|| worktree_busy(&attempt.bg_task_id))?;
        // Do not skip a checkout we could not inspect in favor of older work.
        if slice_execution_has_saved_work(store, &attempt.bg_task_id)? {
            return Ok(Some(attempt.bg_task_id));
        }
    }
    Ok(None)
}

fn validate_execution<'a>(
    store: &AlfonsoCoreStore,
    item_id: Option<&str>,
    value: &'a Value,
    base_is_set: bool,
    work_item_create: bool,
) -> Result<&'a str, ManagerOpError> {
    if work_item_create || item_id.is_none() {
        return Err(refused(MINT_REFUSAL.into()));
    }
    if base_is_set {
        return Err(refused(BASE_REFUSAL.into()));
    }
    let item = item_id.expect("item id checked above");
    let execution = value.as_str().filter(|id| !id.trim().is_empty());
    let executions = store.executions(item).map_err(ManagerOpError::store)?;
    let Some(execution) =
        execution.filter(|id| executions.iter().any(|execution| execution == *id))
    else {
        let rendered = execution
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string());
        return Err(refused(format!(
            "continue_from refused: {rendered} is not an execution of {item}."
        )));
    };
    Ok(execution)
}

fn execution_worktree(
    store: &AlfonsoCoreStore,
    execution: &str,
) -> Result<Option<TaskWorktree>, ManagerOpError> {
    Ok(store
        .get_task(execution)
        .map_err(ManagerOpError::store)?
        .and_then(|task| task.worktree_json)
        .and_then(|raw| serde_json::from_str::<TaskWorktree>(&raw).ok()))
}
