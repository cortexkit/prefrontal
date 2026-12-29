//! The in-process claim that keeps two operations off one worker checkout.

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// Diagnostic facts for a live operation, never a durable lease to steal on age alone.
pub struct WorktreeOpInfo {
    pub name: &'static str,
    pub started: Instant,
    /// How many hold the checkout only to read it. Zero stands for the one operation that
    /// may change it.
    pub readers: usize,
    pub preservation: Option<Arc<crate::worktree::RetryPreservationControl>>,
}

/// A claim ends when its last owner returns or unwinds, even if a waiter was cancelled first.
#[derive(Clone)]
pub struct WorktreeOpGuard(Arc<WorktreeOpClaim>);

struct WorktreeOpClaim {
    set: Arc<Mutex<HashMap<String, WorktreeOpInfo>>>,
    task_id: String,
}

impl WorktreeOpGuard {
    pub fn new(set: Arc<Mutex<HashMap<String, WorktreeOpInfo>>>, task_id: String) -> Self {
        Self(Arc::new(WorktreeOpClaim { set, task_id }))
    }

    pub fn set_retry_preservation(&self, control: Arc<crate::worktree::RetryPreservationControl>) {
        self.0
            .set
            .lock()
            .expect("worktree ops poisoned")
            .get_mut(&self.0.task_id)
            .expect("owned worktree slot")
            .preservation = Some(control);
    }
}

impl Drop for WorktreeOpClaim {
    fn drop(&mut self) {
        {
            let mut set = self.set.lock().expect("worktree ops poisoned");
            match set.get_mut(&self.task_id) {
                Some(op) if op.readers > 1 => {
                    op.readers -= 1;
                    return;
                }
                _ => set.remove(&self.task_id),
            };
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::worktree::release_signal::notify_worktree_op_release_for_test(&self.task_id);
    }
}

/// Where a task's leftovers patch goes: the task-output directory of its parent project, or
/// of the worktree's repository when the task recorded no parent directory.
pub fn leftovers_output_dir(
    task: Option<&ManagerTaskRecord>,
    wt: &crate::worktree::TaskWorktree,
) -> PathBuf {
    task.and_then(crate::task_output::task_output_path)
        .and_then(|path| path.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| Path::new(&wt.repo_root).join(crate::task_output::OUTPUT_DIR))
}
