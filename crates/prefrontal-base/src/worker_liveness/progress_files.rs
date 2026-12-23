//! Cheap positive evidence of editing, not proof of inactivity. Before issuing a verdict,
//! the watchdog confirms with the complete, build-output-pruned worktree activity read.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

use crate::task_lifecycle::worker_visibility::{
    bounded_git, skipped_for_file_change, ProbeTimedOut,
};

pub(super) const SAMPLE_SIZE: usize = 512;

#[derive(Default)]
struct Files {
    index: PathBuf,
    index_modified: Option<std::time::SystemTime>,
    paths: Vec<PathBuf>,
    cursor: usize,
    newest: Option<i64>,
    loaded: bool,
    last_sample_at: Option<Instant>,
    #[cfg(test)]
    visited: usize,
}

#[derive(Default)]
pub(super) struct ProgressFiles(HashMap<PathBuf, Files>);

fn tracked_paths(listing: &[u8]) -> Vec<PathBuf> {
    listing
        .split(|byte| *byte == 0)
        .filter(|s| !s.is_empty())
        .filter(|s| !skipped_for_file_change(&String::from_utf8_lossy(s)))
        .filter_map(|s| {
            crate::worktree::platform::git_path(s)
                .ok()
                .map(PathBuf::from)
        })
        .collect()
}

impl ProgressFiles {
    /// Cache index paths, sample a rotating bounded set of tracked files. Index timestamps
    /// invalidate the path cache but are not progress themselves: git can refresh the index
    /// without any worker edit. New/untracked files are covered by the confirmation read.
    pub(super) fn sample(
        &mut self,
        root: &Path,
        deadline: Instant,
    ) -> Result<Option<i64>, ProbeTimedOut> {
        // Completed workers need no path cache. Live workers sample every ten minutes;
        // expire unused entries without touching any of their files or directories.
        self.0.retain(|_, files| {
            files
                .last_sample_at
                .is_some_and(|at| at.elapsed() < std::time::Duration::from_secs(3600))
        });
        let files = self.0.entry(root.to_path_buf()).or_default();
        files.last_sample_at = Some(Instant::now());
        #[cfg(test)]
        {
            files.visited = 0;
        }
        if files.index.as_os_str().is_empty() {
            let Some((path, false)) =
                bounded_git(root, &["rev-parse", "--git-path", "index"], deadline, 4096)?
            else {
                return Ok(None);
            };
            let path = PathBuf::from(String::from_utf8_lossy(&path).trim_end());
            files.index = if path.is_absolute() {
                path
            } else {
                root.join(path)
            };
        }
        let modified = std::fs::metadata(&files.index)
            .ok()
            .and_then(|m| m.modified().ok());
        if !files.loaded || modified != files.index_modified {
            let Some((listing, false)) = bounded_git(
                root,
                &["ls-files", "-z", "--cached"],
                deadline,
                8 * 1024 * 1024,
            )?
            else {
                return Err(ProbeTimedOut);
            };
            // Keep the worktree prefix once, not once for every tracked file.
            files.paths = tracked_paths(&listing);
            files.index_modified = modified;
            files.loaded = true;
            files.cursor = 0;
        }
        for _ in 0..SAMPLE_SIZE.min(files.paths.len()) {
            if Instant::now() >= deadline {
                return Err(ProbeTimedOut);
            }
            let file = root.join(&files.paths[files.cursor]);
            files.cursor = (files.cursor + 1) % files.paths.len();
            #[cfg(test)]
            {
                files.visited += 1;
            }
            if let Some(at) = std::fs::symlink_metadata(file)
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok())
                .and_then(|at| i64::try_from(at.as_millis()).ok())
            {
                files.newest = Some(files.newest.map_or(at, |old| old.max(at)));
            }
        }
        Ok(files.newest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker_liveness::stall_watchdog::{
        StallProbe, SystemStallProbe, PROCESS_PROBE_TIMEOUT,
    };

    fn git(root: &Path, args: &[&str]) {
        assert!(prefrontal_process::Command::new("git")
            .current_dir(root)
            .args(args)
            .output()
            .unwrap()
            .status
            .success());
    }

    #[test]
    fn cached_paths_omit_repeated_worktree_prefixes() {
        let root = PathBuf::from(format!(
            "/worktrees/{}/worker",
            "long-project-root/".repeat(10)
        ));
        let listing = (0..20_000)
            .map(|index| format!("crates/package/src/component/file-{index:05}.rs\0"))
            .collect::<String>();
        let paths = tracked_paths(listing.as_bytes());
        assert_eq!(paths.len(), 20_000);
        assert!(paths.iter().all(|path| path.is_relative()));
        let vector_bytes = paths.capacity() * std::mem::size_of::<PathBuf>();
        let before = vector_bytes
            + paths
                .iter()
                .map(|path| root.join(path).capacity())
                .sum::<usize>();
        let after = vector_bytes + paths.iter().map(PathBuf::capacity).sum::<usize>();
        assert!(after * 2 < before);
        eprintln!("progress path cache measurement: 20000 tracked paths, root={} B; absolute path capacities={before} B, relative path capacities={after} B", root.as_os_str().len());
    }

    #[test]
    fn bounded_sample_rotates_and_confirmation_catches_new_and_unsampled_files() {
        let scratch = prefrontal_test_support::ScratchDir::new("progress-sample");
        let root = scratch.path();
        git(root, &["init", "-q"]);
        for index in 0..SAMPLE_SIZE + 1 {
            std::fs::write(root.join(format!("file-{index:04}")), "old").unwrap();
        }
        git(root, &["add", "."]);
        let old = std::fs::FileTimes::new()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1));
        for index in 0..SAMPLE_SIZE + 1 {
            std::fs::File::options()
                .write(true)
                .open(root.join(format!("file-{index:04}")))
                .unwrap()
                .set_times(old)
                .unwrap();
        }
        let probe = SystemStallProbe::default();
        let deadline = || Instant::now() + PROCESS_PROBE_TIMEOUT;
        assert_eq!(
            probe.progress(root, "", deadline()).last_file_change_at,
            Some(1000)
        );
        std::fs::write(
            root.join(format!("file-{SAMPLE_SIZE:04}")),
            "edited outside the first sample",
        )
        .unwrap();
        assert!(
            probe
                .confirm_progress(root, "", deadline())
                .last_file_change_at
                .unwrap()
                > 1000
        );
        assert!(
            probe
                .progress(root, "", deadline())
                .last_file_change_at
                .unwrap()
                > 1000,
            "the next bounded sample rotates"
        );
        std::fs::write(root.join("untracked"), "new file").unwrap();
        let new_at =
            crate::worker_liveness::stall_watchdog::modified_ms(&root.join("untracked")).unwrap();
        assert!(
            probe
                .confirm_progress(root, "", deadline())
                .last_file_change_at
                .unwrap()
                >= new_at
        );
        for dir in [
            "target",
            "node_modules",
            ".git/objects",
            "dist",
            "build",
            ".next",
            ".venv",
        ] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
            std::fs::write(root.join(dir).join("output"), "build output").unwrap();
        }
        git(root, &["add", "untracked"]);
        probe.progress(root, "", deadline());
        let files = probe.progress_files.lock().unwrap();
        let files = files.0.get(root).unwrap();
        assert_eq!(files.visited, SAMPLE_SIZE);
        assert!(files.paths.contains(&PathBuf::from("untracked")), "index changes invalidate tracked paths even when the new file is beyond the next sample");
        assert!(files
            .paths
            .iter()
            .all(|path| !skipped_for_file_change(path.to_str().unwrap())));
    }
}
