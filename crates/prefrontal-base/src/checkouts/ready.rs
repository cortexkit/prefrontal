//! Repair needed before a checkout can be used again.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::path::Path;
#[cfg(any(test, feature = "test-support"))]
use std::sync::Mutex;

/// Revival keeps a used checkout's node_modules and refuses one whose store lacks a
/// lock-required package (`worktree_node_replacement_refused`), because the worker's processes
/// may still be reading it. When the task has no live run (its state is terminal) and the
/// process probe finds no process with its working directory inside the checkout, the tree is
/// replaced the way a fresh checkout is hydrated: a clone from a complete source, or a frozen
/// install. A non-terminal state, a live process, or a process probe that cannot answer
/// returns `refusal` unchanged. Called at most once per readiness pass.
pub fn repair_stale_revival_dependencies(
    task_id: &str,
    task_state: &str,
    wt: &mut crate::worktree::TaskWorktree,
    cfg: &crate::worktree::WorktreesConfig,
    preserve: crate::worktree::HydrationRemovalHook<'_>,
    refusal: String,
) -> Result<(), String> {
    let terminal = prefrontal_core::manager::task_state::parse_state_token(task_state)
        .is_some_and(|state| state.is_terminal());
    let in_use = if !terminal {
        Some(format!("task state {task_state} may have a live run"))
    } else {
        match crate::worktree_runtime::activity::live_process_in_worktree(Path::new(&wt.path)) {
            Ok(None) => None,
            Ok(Some(pid)) => Some(format!(
                "live process pid={pid} has cwd inside the worktree"
            )),
            Err(error) => Some(format!("process cwd probe unavailable: {error}")),
        }
    };
    if let Some(reason) = in_use {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] task {task_id}: stale node_modules store in {} not repaired before revival: {reason}",
            wt.path
        );
        return Err(refusal);
    }
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] task {task_id}: repairing node_modules in {} before revival: stale store ({refusal}); task is {task_state} and no process has its cwd inside the worktree",
        wt.path
    );
    crate::worktree::hydrate_task_dependencies(
        wt,
        cfg,
        Some(preserve),
        crate::worktree::ExistingDependencies::MayReplace,
    )
}

#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_BRANCH_READY_ERROR_IDENTITY_BREAK: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
pub static RECLAIM_BRANCH_READY_IDENTITY_REFUSALS: Mutex<Vec<String>> = Mutex::new(Vec::new());
