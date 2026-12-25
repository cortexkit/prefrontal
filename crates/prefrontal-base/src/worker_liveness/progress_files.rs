//! Cheap positive evidence of editing, not proof of inactivity. Before issuing a verdict,
//! the watchdog confirms with the complete, build-output-pruned worktree activity read.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use prefrontal_core::held_bytes;

use crate::task_lifecycle::worker_visibility::{
    bounded_git, skipped_for_file_change, ProbeTimedOut,
};

pub(super) const SAMPLE_SIZE: usize = 512;

#[derive(Default)]
struct Files {
    index: PathBuf,
    index_modified: Option<std::time::SystemTime>,
    paths: Arc<TrackedPaths>,
    /// Where the next sample starts in `paths`.
    cursor: usize,
    newest: Option<i64>,
    loaded: bool,
    last_sample_at: Option<Instant>,
    #[cfg(test)]
    visited: usize,
}

#[derive(Default)]
pub(super) struct ProgressFiles(HashMap<PathBuf, Files>);

held_bytes!(Files { index, paths });
held_bytes!(entries(0) ProgressFiles { 0 });
held_bytes!(TrackedPaths { text });

/// The sampled files of a checkout relative to its root, as git lists them. It
/// stays text because a path value of its own per file takes several times the
/// memory, for as long as the worker lives.
#[derive(Default, PartialEq)]
struct TrackedPaths {
    /// Every path with a zero byte behind it.
    text: Box<[u8]>,
    count: usize,
}

impl TrackedPaths {
    fn new(listing: &[u8]) -> Self {
        let (mut text, mut count) = (Vec::with_capacity(listing.len() + 1), 0);
        let paths = listing
            .split(|byte| *byte == 0)
            .filter(|path| !path.is_empty())
            .filter(|path| !skipped_for_file_change(&String::from_utf8_lossy(path)))
            .filter(|path| crate::worktree::platform::git_path(path).is_ok());
        for path in paths {
            text.extend_from_slice(path);
            text.push(0);
            count += 1;
        }
        Self {
            text: text.into(),
            count,
        }
    }

    /// The path that starts at `cursor`, which moves on to the next one and from
    /// the last one back to the first.
    fn next(&self, cursor: &mut usize) -> Option<&Path> {
        let rest = self.text.get(*cursor..)?;
        let path = &rest[..rest.iter().position(|byte| *byte == 0)?];
        *cursor += path.len() + 1;
        if *cursor == self.text.len() {
            *cursor = 0;
        }
        crate::worktree::platform::git_path(path)
            .ok()
            .map(Path::new)
    }
}

impl ProgressFiles {
    /// The checkouts of one repository mostly track the same files, so equal
    /// listings are kept once.
    fn shared(&self, paths: TrackedPaths) -> Arc<TrackedPaths> {
        self.0
            .values()
            .find(|files| *files.paths == paths)
            .map_or_else(|| Arc::new(paths), |files| Arc::clone(&files.paths))
    }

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
        let mut files = self.0.entry(root.to_path_buf()).or_default();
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
            let paths = self.shared(TrackedPaths::new(&listing));
            files = self.0.get_mut(root).expect("entered above");
            files.paths = paths;
            files.index_modified = modified;
            files.loaded = true;
            files.cursor = 0;
        }
        for _ in 0..SAMPLE_SIZE.min(files.paths.count) {
            if Instant::now() >= deadline {
                return Err(ProbeTimedOut);
            }
            let Some(path) = files.paths.next(&mut files.cursor) else {
                break;
            };
            let file = root.join(path);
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

    fn listed(paths: &TrackedPaths) -> Vec<PathBuf> {
        let mut cursor = 0;
        (0..paths.count)
            .map(|_| paths.next(&mut cursor).unwrap().to_owned())
            .collect()
    }

    #[test]
    fn cached_paths_walk_the_listing_in_order_and_start_over_after_the_last() {
        let paths = TrackedPaths::new(b"a b.rs\0target/skipped\0src/\xc3\xa9.rs\0z\0");
        assert_eq!(
            listed(&paths),
            ["a b.rs", "src/é.rs", "z"].map(PathBuf::from)
        );
        let mut cursor = 0;
        let walked: Vec<_> = (0..5)
            .map(|_| paths.next(&mut cursor).unwrap().to_str().unwrap())
            .collect();
        assert_eq!(walked, ["a b.rs", "src/é.rs", "z", "a b.rs", "src/é.rs"]);
        for listing in ["", "target/skipped\0"] {
            let none = TrackedPaths::new(listing.as_bytes());
            assert_eq!((none.count, none.next(&mut 0)), (0, None));
        }
    }

    #[test]
    fn checkouts_with_the_same_files_share_a_listing_but_not_its_cursor() {
        let scratch = prefrontal_test_support::ScratchDir::new("progress-shared");
        let mut progress = ProgressFiles::default();
        let checkouts = [
            ("one", SAMPLE_SIZE + 1),
            ("two", SAMPLE_SIZE + 1),
            ("other", 3),
        ];
        for (name, files) in checkouts {
            let root = scratch.path().join(name);
            std::fs::create_dir(&root).unwrap();
            git(&root, &["init", "-q"]);
            for index in 0..files {
                std::fs::write(root.join(format!("file-{index:04}")), "text").unwrap();
            }
            git(&root, &["add", "."]);
            let deadline = Instant::now() + PROCESS_PROBE_TIMEOUT;
            assert!(progress.sample(&root, deadline).unwrap().is_some());
        }
        let files = |name: &str| &progress.0[&scratch.path().join(name)];
        assert!(Arc::ptr_eq(&files("one").paths, &files("two").paths));
        assert!(!Arc::ptr_eq(&files("one").paths, &files("other").paths));
        let first = scratch.path().join("one");
        let next = files("two").cursor;
        progress
            .sample(&first, Instant::now() + PROCESS_PROBE_TIMEOUT)
            .unwrap();
        assert_eq!(progress.0[&scratch.path().join("two")].cursor, next);
        assert_ne!(progress.0[&first].cursor, next);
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
        let paths = listed(&files.paths);
        assert!(paths.contains(&PathBuf::from("untracked")), "index changes invalidate tracked paths even when the new file is beyond the next sample");
        assert!(paths
            .iter()
            .all(|path| !skipped_for_file_change(path.to_str().unwrap())));
    }
}
