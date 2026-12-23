use std::collections::HashSet;
use std::sync::Arc;

use prefrontal_core::manager::store::{ManagerStoreError, ManagerStoreResult};
use prefrontal_core::write_ledger::{current_store_label, with_store_label};
use prefrontal_core_store::AlfonsoCoreStore;

use crate::worktree::TaskWorktree;

/// A starting task already has a checkout in flight, so avoid warming another for its repo.
pub async fn starting_repositories(
    store: Arc<AlfonsoCoreStore>,
) -> ManagerStoreResult<HashSet<String>> {
    let label = current_store_label().unwrap_or_else(|| "worktree.starting_tasks".into());
    match tokio::task::spawn_blocking(move || {
        with_store_label(label, || store.starting_worktree_checkouts()).map(|checkouts| {
            checkouts
                .into_iter()
                .filter_map(|json| serde_json::from_str::<TaskWorktree>(&json).ok())
                .map(|worktree| worktree.repo_root)
                .collect()
        })
    })
    .await
    {
        Ok(read) => read.map_err(|error| ManagerStoreError(error.to_string())),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(ManagerStoreError(error.to_string())),
    }
}
