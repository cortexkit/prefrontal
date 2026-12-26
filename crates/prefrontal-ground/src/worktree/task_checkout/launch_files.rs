//! The files that a launch put into a checkout, once that checkout had to be made again. Git
//! brings back the branch, but nothing that it ignores.

use super::super::{hydrated_content_digests, hydration_content_digest, HydrationOmission};
use super::{task_checkout_is_missing, TaskWorktree};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// Marks the entries here among the files that a checkout's record names as left out.
const MADE_AGAIN: &str = "the checkout was made again";

/// What is known about the copies made at launch. Read it before the checkout is made again:
/// the record of the copies goes with the old one.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct LaunchFiles {
    digests: BTreeMap<String, String>,
}

impl LaunchFiles {
    /// `launch_hashes` are the ones on the task's row. They cover fewer files than the record
    /// beside the checkout, but outlive it.
    pub fn recorded(worktree: &TaskWorktree, launch_hashes: BTreeMap<String, String>) -> Self {
        let mut digests: BTreeMap<_, _> = launch_hashes
            .into_iter()
            .map(|(path, record)| {
                let hash = record.split_once(':').map_or(&*record, |(hash, _)| hash);
                (path, format!("file:{hash}"))
            })
            .collect();
        digests.extend(hydrated_content_digests(&worktree.path));
        Self { digests }
    }

    /// Does the project's checkout still hold the bytes that the worker started with?
    pub fn unchanged(&self, repo_root: &str, relative: &str) -> bool {
        let root = Path::new(repo_root);
        self.digests.get(relative).is_some_and(|recorded| {
            hydration_content_digest(root, &root.join(relative)).as_ref() == Some(recorded)
        })
    }

    /// Put on the checkout's record which of the launch's files it lacks. `others` are files
    /// that belong there, too, whether their copies were recorded or not.
    pub fn note_missing(&self, worktree: &mut TaskWorktree, others: BTreeSet<String>) {
        let left_out: BTreeSet<_> = worktree
            .launch_hydration_omissions
            .iter()
            .filter(|entry| entry.reason != MADE_AGAIN)
            .map(|entry| entry.path().to_owned())
            .collect();
        let mut expected = others;
        expected.extend(self.digests.keys().cloned());
        forget_missing(worktree);
        for path in expected.difference(&left_out) {
            if is_missing(worktree, path) {
                worktree
                    .launch_hydration_omissions
                    .push(HydrationOmission::new(path.as_str(), None, MADE_AGAIN));
            }
        }
    }
}

fn is_missing(worktree: &TaskWorktree, relative: &str) -> bool {
    task_checkout_is_missing(&Path::new(&worktree.path).join(relative).to_string_lossy())
}

/// What the head and the worker have to know about a checkout that was made again. A file that
/// arrived since then, by hand or with a later message, isn't named anymore.
pub fn missing_files_notice(worktree: &TaskWorktree) -> Option<String> {
    const SHOWN: usize = 50;
    let missing: Vec<_> = worktree
        .launch_hydration_omissions
        .iter()
        .filter(|entry| entry.reason == MADE_AGAIN && is_missing(worktree, entry.path()))
        .map(|entry| entry.path().replace(['\n', '\r'], " "))
        .collect();
    let mut paths = missing[..missing.len().min(SHOWN)].join(", ");
    if missing.len() > SHOWN {
        paths.push_str(&format!(" and {} more", missing.len() - SHOWN));
    }
    (!missing.is_empty()).then(|| {
        format!("The checkout was made again. These files from the launch aren't in it: {paths}.")
    })
}

/// The worker knows now. Returns whether the record named any file.
pub fn forget_missing(worktree: &mut TaskWorktree) -> bool {
    let entries = &mut worktree.launch_hydration_omissions;
    let before = entries.len();
    entries.retain(|entry| entry.reason != MADE_AGAIN);
    entries.len() != before
}
