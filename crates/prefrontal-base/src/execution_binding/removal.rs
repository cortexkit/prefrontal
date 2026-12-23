use super::{policy_refusal, verify, verify_sync, BindingRefusal};
use crate::projects_consumer::ProjectsConsumer;
use crate::task_lifecycle::launch_admission::verify_legacy_checkout_paths;
use crate::worktree::{self, TaskWorktree, WorktreesConfig};
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use std::{borrow::Cow, path::Path, sync::Arc};

#[derive(Clone, Copy)]
pub enum RemovalKind {
    Checkout,
    RemainingBranch,
    MissingRegistration,
}

impl RemovalKind {
    fn registry_worktree(self, worktree: &TaskWorktree) -> Cow<'_, TaskWorktree> {
        if matches!(self, Self::MissingRegistration) {
            // A dangling gitdir cannot answer identity queries. Verify the main repository;
            // the caller separately checks that the dangling pointer belongs to it.
            let mut repository = worktree.clone();
            repository.path.clone_from(&repository.repo_root);
            Cow::Owned(repository)
        } else {
            Cow::Borrowed(worktree)
        }
    }

    fn can_use_local_evidence(self, worktree: &TaskWorktree) -> bool {
        worktree.recorded_execution_binding().is_none()
            && !matches!(self, Self::MissingRegistration)
    }
}

/// Local evidence can authorize cleanup, not new Git effects. If it is insufficient, keep
/// the registry verification that already applies to bound and other legacy checkouts.
pub async fn verify_removal(
    consumer: Arc<dyn ProjectsConsumer>,
    store: Arc<AlfonsoCoreStore>,
    config: &WorktreesConfig,
    task_id: &str,
    worktree: &TaskWorktree,
    kind: RemovalKind,
) -> Result<(), BindingRefusal> {
    if kind.can_use_local_evidence(worktree) {
        let (store, config, task_id, worktree) = (
            Arc::clone(&store),
            config.clone(),
            task_id.to_owned(),
            worktree.clone(),
        );
        if tokio::task::spawn_blocking(move || {
            verify_legacy_removal(&store, &config, &task_id, &worktree, kind).is_ok()
        })
        .await
        .unwrap_or(false)
        {
            return Ok(());
        }
    }
    verify(
        consumer.as_ref(),
        &store,
        &kind.registry_worktree(worktree),
        true,
    )
    .await
}

pub fn verify_removal_sync(
    consumer: Arc<dyn ProjectsConsumer>,
    store: Arc<AlfonsoCoreStore>,
    config: &WorktreesConfig,
    task_id: &str,
    worktree: &TaskWorktree,
    kind: RemovalKind,
) -> Result<(), BindingRefusal> {
    if kind.can_use_local_evidence(worktree)
        && verify_legacy_removal(&store, config, task_id, worktree, kind).is_ok()
    {
        return Ok(());
    }
    verify_sync(consumer, store, &kind.registry_worktree(worktree), true)
}

pub(super) fn verify_legacy_removal(
    store: &AlfonsoCoreStore,
    config: &WorktreesConfig,
    task_id: &str,
    worktree: &TaskWorktree,
    kind: RemovalKind,
) -> Result<(), BindingRefusal> {
    let unverifiable = || BindingRefusal::new("root_identity_unverifiable");
    if !kind.can_use_local_evidence(worktree) {
        return Err(unverifiable());
    }
    let task = store
        .get_task(task_id)
        .ok()
        .flatten()
        .ok_or_else(unverifiable)?;
    let recorded = worktree::task_checkout::parse_worktree(&task).ok_or_else(unverifiable)?;
    if recorded.recorded_execution_binding().is_some()
        || recorded.path != worktree.path
        || recorded.repo_root != worktree.repo_root
        || recorded.branch != worktree.branch
    {
        return Err(unverifiable());
    }
    if task.finalized_at.is_none() {
        let state = task.task_state.as_deref().unwrap_or(&task.status_snapshot);
        if !matches!(kind, RemovalKind::Checkout)
            || !crate::state_token::is_terminal_stored_state(state)
            || store.closed_execution_stop_confirmed(task_id) != Ok(true)
            || store.execution_has_open_work_item(task_id) != Ok(false)
        {
            return Err(unverifiable());
        }
    }

    let root = worktree::resolve_worktree_root(&config.root, &worktree.repo_root)
        .map_err(|_| unverifiable())?;
    let nested = config
        .reclaim_nested_containers
        .iter()
        .map(Into::into)
        .collect::<Vec<_>>();
    let branch_only = matches!(kind, RemovalKind::RemainingBranch);
    crate::disk_truth::recorded_checkout_container(
        &root,
        &nested,
        task_id,
        Path::new(&worktree.path),
        branch_only,
    )
    .map_err(|message| BindingRefusal {
        code: "root_identity_unverifiable",
        message,
    })?;
    verify_legacy_checkout_paths(&worktree.repo_root, &worktree.path, !branch_only)
        .map_err(policy_refusal)?;

    if branch_only {
        // Without the checkout's common directory, require the exact tip recorded by the
        // previous removal attempt for this run, at the task's branch in its recorded repo.
        let record: serde_json::Value =
            serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
                .map_err(|_| unverifiable())?;
        let tip = record["tipSha"].as_str().ok_or_else(unverifiable)?;
        if record["tipRecordedAt"].as_i64().is_none()
            || record["tipRunStartedAt"].as_i64()
                != Some(task.started_at.unwrap_or(task.time_created))
            || worktree::task_branch_tip_for_cleanup(worktree)
                .ok()
                .flatten()
                .as_deref()
                != Some(tip)
        {
            return Err(unverifiable());
        }
    }
    Ok(())
}
