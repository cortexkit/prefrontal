use std::sync::{Arc, Mutex, OnceLock};

use prefrontal_core::manager::store::{ManagerStoreResult, WorktreePoolRecentLaunchRepo};
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;

/// A repository keeps warm slots only while one of its launches is in this window.
const RECENT_WINDOW_MS: i64 = 7 * 24 * 60 * 60_000;

type Ranking = Arc<[WorktreePoolRecentLaunchRepo]>;

struct RankedWindow {
    revision: u64,
    cutoff: i64,
    rows: Ranking,
}

#[derive(Default)]
pub struct PoolMaintenanceState {
    /// Resolve the daemon's project root once; in production it is a temp directory.
    pub project_repo_root: OnceLock<Option<String>>,
    ranking: Mutex<Option<RankedWindow>>,
}

impl PoolMaintenanceState {
    pub fn recent_launches(
        &self,
        store: &AlfonsoCoreStore,
        now: i64,
    ) -> ManagerStoreResult<Option<Ranking>> {
        let cutoff = now.saturating_sub(RECENT_WINDOW_MS);
        let feed = store.change_feed();
        let mut ranking = self.ranking.lock().expect("pool ranking poisoned");
        let revision = feed
            .worktree_launch_revision()
            .filter(|_| !store.is_read_only());
        if let Some(window) = ranking.as_ref().filter(|window| {
            revision == Some(window.revision)
                && cutoff >= window.cutoff
                && window
                    .rows
                    .last()
                    .is_none_or(|oldest| oldest.last_launched_at >= cutoff)
        }) {
            return Ok(Some(Arc::clone(&window.rows)));
        }

        *ranking = None;
        let rows: Ranking = store.list_worktree_pool_recent_launch_repos(cutoff)?.into();
        // A commit crossing this read may have changed the rows that determine
        // who keeps a warm slot. Return no ranking until the read observes a stable snapshot.
        let Some(revision) = revision.filter(|r| feed.worktree_launch_revision() == Some(*r))
        else {
            return Ok(None);
        };
        *ranking = Some(RankedWindow {
            revision,
            cutoff,
            rows: Arc::clone(&rows),
        });
        Ok(Some(rows))
    }
}

/// The test rig's repository ranks after every recently launched repository.
pub fn warm_repository_order(
    recent: &[WorktreePoolRecentLaunchRepo],
    daemon_repository: Option<String>,
) -> Vec<String> {
    let mut order = Vec::with_capacity(recent.len() + 1);
    for repo in recent {
        if !order.contains(&repo.repo_root) {
            order.push(repo.repo_root.clone());
        }
    }
    if let Some(repo) = daemon_repository {
        if !order.contains(&repo) {
            order.push(repo);
        }
    }
    order
}

#[cfg(test)]
#[path = "pool_ranking_tests.rs"]
mod tests;
