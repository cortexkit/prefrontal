//! Test seam for watching the detached worktree removal tasks a test schedules.
//! Expanded beside `worktree_runtime_items!` at the composition root, so the
//! `#[cfg(test)]` items compile with the crate whose tests use them.

#[macro_export]
macro_rules! worktree_removal_test_seam_items {
    () => {
        /// Test seam: the detached removal tasks started for each task a test asked to watch, both by
        /// finalized cleanup (`schedule_worktree_removal_at`) and by the disk-truth reclaim pass.
        /// Removal runs git and filesystem work in the background after the
        /// scheduling call returns, so a test that polls the task row for a fixed number of
        /// iterations races that work and fails whenever the machine is slow. Awaiting the removal
        /// task itself waits for its real outcome, however long it takes, without a time bound.
        #[cfg(any(test, feature = "test-support"))]
        type WatchedWorktreeRemovals = HashMap<String, Vec<tokio::task::JoinHandle<()>>>;
        #[cfg(any(test, feature = "test-support"))]
        static WATCHED_WORKTREE_REMOVALS: std::sync::LazyLock<Mutex<WatchedWorktreeRemovals>> =
            std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

        /// Start collecting the removal tasks scheduled for `task_id` from now on.
        #[cfg(any(test, feature = "test-support"))]
        pub fn watch_worktree_removals_for_test(task_id: &str) {
            WATCHED_WORKTREE_REMOVALS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(task_id.to_string(), Vec::new());
        }

        /// Keep a scheduled removal task's handle when a test watches its task; otherwise it stays
        /// detached, exactly as in production.
        #[cfg(any(test, feature = "test-support"))]
        fn record_scheduled_worktree_removal(task_id: &str, removal: tokio::task::JoinHandle<()>) {
            if let Some(removals) = WATCHED_WORKTREE_REMOVALS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get_mut(task_id)
            {
                removals.push(removal);
            }
        }

        #[cfg(any(test, feature = "test-support"))]
        type TerminalCachePassHook = Arc<dyn Fn() + Send + Sync>;
        #[cfg(any(test, feature = "test-support"))]
        pub static TERMINAL_CACHE_PASS_HOOKS: std::sync::LazyLock<
            Mutex<HashMap<String, TerminalCachePassHook>>,
        > = std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

        #[cfg(any(test, feature = "test-support"))]
        fn observe_terminal_cache_pass(config: &crate::worktree::WorktreesConfig) {
            let hook = config
                .root
                .as_ref()
                .and_then(|root| TERMINAL_CACHE_PASS_HOOKS.lock().unwrap().get(root).cloned());
            if let Some(hook) = hook {
                hook();
            }
        }

        #[cfg(any(test, feature = "test-support"))]
        #[derive(Clone, Copy, PartialEq, Eq)]
        pub enum TerminalCachePurgeStage {
            BeforeClaim,
            AfterClaim,
            Finished,
        }

        #[cfg(any(test, feature = "test-support"))]
        type TerminalCachePurgeHook = Arc<dyn Fn(TerminalCachePurgeStage) + Send + Sync>;
        #[cfg(any(test, feature = "test-support"))]
        pub static TERMINAL_CACHE_PURGE_HOOKS: std::sync::LazyLock<
            Mutex<HashMap<String, TerminalCachePurgeHook>>,
        > = std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

        #[cfg(any(test, feature = "test-support"))]
        fn observe_terminal_cache_purge(task_id: &str, stage: TerminalCachePurgeStage) {
            let hook = TERMINAL_CACHE_PURGE_HOOKS
                .lock()
                .unwrap()
                .get(task_id)
                .cloned();
            if let Some(hook) = hook {
                hook(stage);
            }
        }

        /// Stop watching `task_id`, wait for every removal task scheduled for it since
        /// `watch_worktree_removals_for_test`, and return how many there were. A removal task that
        /// panicked fails the calling test.
        #[cfg(any(test, feature = "test-support"))]
        pub async fn join_watched_worktree_removals_for_test(task_id: &str) -> usize {
            let removals = WATCHED_WORKTREE_REMOVALS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(task_id)
                .unwrap_or_default();
            let count = removals.len();
            for removal in removals {
                removal
                    .await
                    .expect("scheduled worktree removal task failed");
            }
            count
        }

        /// Claim a task's worktree-op slot in `ops`; None when another operation holds it.
        #[cfg(any(test, feature = "test-support"))]
        pub fn claim_worktree_op_slot(
            ops: &Arc<Mutex<HashMap<String, WorktreeOpInfo>>>,
            task_id: &str,
        ) -> Option<WorktreeOpGuard> {
            claim_named_worktree_op_slot(ops, task_id, "worktree preparation/readiness or removal")
        }
    };
}

pub use crate::worktree_removal_test_seam_items;
