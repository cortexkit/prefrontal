//! Clears what a worker had to be told about a checkout that was made again.

use super::work_service::WorkService;
use crate::worktree::task_checkout::{launch_files, parse_worktree};
use prefrontal_core::manager::store::WorktreeCasOutcome;
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::{json, Value};

impl WorkService {
    /// A message with the notice is on its way, so the next one goes without it. If this write
    /// loses against another one twice, the worker reads the notice once more.
    pub(super) fn launch_files_told(&self, task_id: &str) {
        for _ in 0..2 {
            let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
                return;
            };
            let Some(mut worktree) = parse_worktree(&task) else {
                return;
            };
            if !launch_files::forget_missing(&mut worktree) {
                return;
            }
            let Some(Ok(mut record)) = task
                .worktree_json
                .as_deref()
                .map(serde_json::from_str::<Value>)
            else {
                return;
            };
            // The record can hold more than `TaskWorktree` knows, such as cleanup marks.
            record["launchHydrationOmissions"] = json!(worktree.launch_hydration_omissions);
            let written = self.ctx.store.set_worktree(
                task_id,
                &record.to_string(),
                task.worktree_version,
                crate::clock::now_ms(),
            );
            if !matches!(written, Ok(WorktreeCasOutcome::Lost { .. })) {
                return;
            }
        }
    }
}
