//! Makes a checkout again that is gone while its task goes on, with the files its launch had
//! put there.

use crate::task_lifecycle::work_attachments;
use crate::worktree::task_checkout::launch_files::LaunchFiles;
use crate::worktree::{
    finish_interrupted_removal, hydration_attached_inputs, recreate_task_worktree_from_branch,
    task_checkout_is_missing, worktree_include, TaskWorktree, WorktreeError, WorktreesConfig,
};
use prefrontal_core::manager::store::{ManagerTaskStore, WorktreeCasOutcome};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;

/// While a checkout is made again, the task's record keeps under this key what the launch had
/// put into it. Making it deletes the old checkout's own list, and core can stop before it has
/// noted which files are missing. The write that stores that note drops the key, because it
/// writes the fields of `TaskWorktree` only.
const BEING_MADE_AGAIN: &str = "checkoutBeingMadeAgain";

pub struct RecreatedCheckout {
    launch: LaunchFiles,
    attached: BTreeSet<String>,
}

/// Whether a finished task's checkout is gone. One that an interrupted removal had moved aside
/// is put back first, and one that it was deleting is deleted. `None` means that this didn't
/// work now, so the next pass has to look again.
pub async fn is_gone(path: &str) -> Option<bool> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        if let Err(error) = finish_interrupted_removal(&path) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: an interrupted removal of {path} isn't finished yet: {error}");
            return None;
        }
        Some(matches!(Path::new(&path).try_exists(), Ok(false)))
    })
    .await
    .ok()
    .flatten()
}

/// `version` is the one of the record that `task` holds, and moves on when this writes it.
/// Also returns the files of a checkout that core stopped making before they were compared.
/// The attached files and the ones from `.worktreeinclude` come back before the dependencies
/// are set up, which may need them. `note_missing` has to follow once everything else is there.
pub fn make_if_gone(
    store: &AlfonsoCoreStore,
    worktree: &mut TaskWorktree,
    config: &WorktreesConfig,
    task: &ManagerTaskRecord,
    version: &mut i64,
) -> Result<Option<RecreatedCheckout>, WorktreeError> {
    let mut record: Value = task
        .worktree_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    let interrupted = LaunchFiles::deserialize(&record[BEING_MADE_AGAIN]).ok();
    let gone = task_checkout_is_missing(&worktree.path);
    if !gone && interrupted.is_none() {
        return Ok(None);
    }
    let launch = interrupted.unwrap_or_else(|| {
        let hashes = crate::internal_docs::parse_launch_hashes(task)
            .ok()
            .flatten()
            .unwrap_or_default();
        let launch = LaunchFiles::recorded(worktree, hashes);
        record[BEING_MADE_AGAIN] = json!(launch);
        let id = &task.background_task_id;
        match store.set_worktree(id, &record.to_string(), *version, crate::clock::now_ms()) {
            Ok(WorktreeCasOutcome::Applied { new_version }) => *version = new_version,
            // The caller's own write is refused for the same reason and starts over.
            Ok(WorktreeCasOutcome::Lost { .. }) => {}
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: the launch files of {id} weren't recorded before its checkout is made again: {error}"
            ),
        }
        launch
    });
    if gone {
        *worktree = recreate_task_worktree_from_branch(worktree, config)?;
    }
    let made = &*worktree;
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
    Ok(Some(RecreatedCheckout { launch, attached }))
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
