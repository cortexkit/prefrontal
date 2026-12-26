//! Makes a checkout again that is gone while its task goes on, with the files its launch had
//! put there.

use crate::task_lifecycle::work_attachments;
use crate::worktree::task_checkout::launch_files::LaunchFiles;
use crate::worktree::{
    hydration_attached_inputs, recreate_task_worktree_from_branch, worktree_include, TaskWorktree,
    WorktreeError, WorktreesConfig,
};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use std::collections::BTreeSet;
use std::path::Path;

pub struct RecreatedCheckout {
    launch: LaunchFiles,
    attached: BTreeSet<String>,
}

/// The attached files and the ones from `.worktreeinclude` come back before the dependencies
/// are set up, which may need them. `note_missing` has to follow once everything else is there.
pub fn make(
    worktree: &TaskWorktree,
    config: &WorktreesConfig,
    task: &ManagerTaskRecord,
) -> Result<(TaskWorktree, RecreatedCheckout), WorktreeError> {
    let hashes = crate::internal_docs::parse_launch_hashes(task)
        .ok()
        .flatten()
        .unwrap_or_default();
    let launch = LaunchFiles::recorded(worktree, hashes);
    let made = recreate_task_worktree_from_branch(worktree, config)?;
    worktree_include::copy_before_dependencies(&made.repo_root, &made.path);
    let attached = hydration_attached_inputs(&made.repo_root, task.initial_prompt_json.as_deref());
    for path in &attached {
        // The person may have put other private data into the original since the launch. The
        // head has to decide whether the worker may read that.
        if !launch.unchanged(&made.repo_root, path) {
            continue;
        }
        let copied = work_attachments::read(Path::new(&made.repo_root), &json!([path]))
            .and_then(|files| work_attachments::copy(Path::new(&made.path), &files));
        if let Err(error) = copied {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: {path} wasn't copied into the recreated checkout {}: {}",
                made.path, error.message
            );
        }
    }
    Ok((made, RecreatedCheckout { launch, attached }))
}

impl RecreatedCheckout {
    pub fn note_missing(self, worktree: &mut TaskWorktree) {
        let mut expected = self.attached;
        if let Some(listed) = worktree_include::hydrate(&worktree.repo_root, &worktree.path) {
            expected.extend(listed.failed_paths().iter().cloned());
        }
        self.launch.note_missing(worktree, expected);
    }
}
