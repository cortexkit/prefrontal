//! Load the changed files of a review range with their patches and Rust test regions.

use super::{candidate_blobs, diff_patch, parse_numstat, path_selection, DiffFile, FileStat};
use crate::worktree::TaskWorktree;
use serde_json::Value;

/// A resolved range, the repository that holds it, and how to run Git there.
pub(super) struct Patches<'a, G> {
    pub(super) repo: &'a str,
    pub(super) range: &'a str,
    pub(super) candidate: &'a str,
    pub(super) git: &'a G,
}

impl<G: Fn(&str, &[&str], &[u8]) -> Result<Vec<u8>, String>> Patches<'_, G> {
    /// Every changed file with its hunks, and the size of the whole patch.
    pub(super) fn all(&self) -> Result<(Vec<DiffFile>, usize), String> {
        let raw_diff = self.diff(&[])?;
        let files = self.files(&self.stats()?, &raw_diff)?;
        Ok((files, raw_diff.len()))
    }

    /// Every changed file, but only the `requested` ones with their hunks and test regions, and
    /// the size of the patches read for them.
    ///
    /// `None` when only the whole patch answers: a read failed, or Git pairs renames differently
    /// when it sees nothing but the requested paths.
    pub(super) fn requested(
        &self,
        requested: &[Value],
        worktree: &TaskWorktree,
    ) -> Option<(Vec<DiffFile>, usize)> {
        let stats = self.stats().ok()?;
        let mut files: Vec<_> = stats
            .iter()
            .map(|stat| DiffFile {
                path: stat.path.clone(),
                rename_from: stat.rename_from.clone(),
                insertions: stat.insertions,
                deletions: stat.deletions,
                hunks: String::new(),
                cfg_test_regions: Vec::new(),
            })
            .collect();
        let (selected, _) =
            path_selection::matching_files(&files, self.repo, requested, Some(worktree), |_| true);
        if selected.is_empty() {
            return Some((files, 0));
        }
        let wanted: Vec<_> = selected.iter().map(|index| stats[*index].clone()).collect();
        // Git recognizes a rename only when it sees both of its paths.
        let paths: Vec<_> = wanted
            .iter()
            .flat_map(|stat| [Some(stat.path.as_str()), stat.rename_from.as_deref()])
            .flatten()
            .collect();
        let raw_diff = self.diff(&paths).ok()?;
        // Fails when the patch holds other files or other rename pairs than the whole range.
        let loaded = self.files(&wanted, &raw_diff).ok()?;
        for (index, file) in selected.into_iter().zip(loaded) {
            files[index] = file;
        }
        Some((files, raw_diff.len()))
    }

    /// The patch of `paths`, or of the whole range when there are none. The Git command policy
    /// makes Git take each path literally.
    fn diff(&self, paths: &[&str]) -> Result<Vec<u8>, String> {
        let range = self.range;
        let mut args = vec![
            "diff",
            "--no-ext-diff",
            "--no-color",
            "--find-renames",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--unified=3",
            "--end-of-options",
            range,
            "--",
        ];
        args.extend_from_slice(paths);
        (self.git)(self.repo, &args, &[])
            .map_err(|error| format!("git could not produce {range}: {error}"))
    }

    fn stats(&self) -> Result<Vec<FileStat>, String> {
        let range = self.range;
        let raw = (self.git)(
            self.repo,
            &[
                "diff",
                "--no-ext-diff",
                "--find-renames",
                "--numstat",
                "-z",
                "--end-of-options",
                range,
                "--",
            ],
            &[],
        )
        .map_err(|error| format!("git could not stat {range}: {error}"))?;
        parse_numstat(&raw)
    }

    fn files(&self, stats: &[FileStat], raw_diff: &[u8]) -> Result<Vec<DiffFile>, String> {
        let diff_text = String::from_utf8_lossy(raw_diff);
        let mut hunks = diff_patch::hunks_by_path(&diff_text)?;
        if stats.len() != hunks.len() {
            return Err(format!(
                "git diff/stat file counts disagree (diff {}, stat {})",
                hunks.len(),
                stats.len()
            ));
        }
        let mut test_regions =
            candidate_blobs::test_regions(self.repo, self.candidate, stats, self.git)?;
        stats
            .iter()
            .map(|stat| {
                Ok(DiffFile {
                    path: stat.path.clone(),
                    rename_from: stat.rename_from.clone(),
                    insertions: stat.insertions,
                    deletions: stat.deletions,
                    hunks: diff_patch::take_hunks(
                        &mut hunks,
                        &stat.path,
                        stat.rename_from.as_deref(),
                    )?,
                    cfg_test_regions: test_regions.remove(&stat.path).unwrap_or_default(),
                })
            })
            .collect()
    }
}
