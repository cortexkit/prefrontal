use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::changed_text::Subject;
use crate::git_input::{resolve_treeish, GitObjectKind};

use super::super::render::short_revision;

pub enum Target {
    Changes(Subject),
    Commits(RangeCommits),
}

/// A commit or range with all revision names replaced by full Git object IDs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PinnedRevision {
    Commit(String),
    Range {
        from: String,
        to: String,
        symmetric: bool,
    },
}

/// The commits a revision set resolves to, oldest first, plus what the review
/// reply must say about the commits it leaves out.
pub struct RangeCommits {
    /// Pinned commit or range endpoints, abbreviated for the review header.
    pub resolved_label: String,
    pub commits: Vec<String>,
    /// Commits in the range that touch none of the named files. They are left
    /// out of the review entirely, so the reply reports only their count.
    pub untouched: usize,
    /// Merge commits in the range. A merge brings the merged branch's commits
    /// into `A..B`, which is rarely what a branch review means.
    pub merges: usize,
}

fn commit(root: &Path, revision: &str) -> Result<String, String> {
    let object = resolve_treeish(root, revision.trim())?;
    if object.kind != GitObjectKind::Commit {
        return Err(format!("{revision:?} is not a commit"));
    }
    Ok(object.id)
}

fn pending_changes(target: &str) -> Option<Subject> {
    match target.trim() {
        "staged" => Some(Subject::Staged),
        "uncommitted" => Some(Subject::Uncommitted),
        _ => None,
    }
}

pub fn is_revision(target: &str) -> bool {
    pending_changes(target).is_none()
}

pub fn pin_revision(root: &Path, target: &str) -> Result<PinnedRevision, String> {
    let target = target.trim();
    for (separator, symmetric) in [("...", true), ("..", false)] {
        if let Some((from, to)) = target.split_once(separator) {
            return Ok(PinnedRevision::Range {
                from: commit(root, from)?,
                to: commit(root, to)?,
                symmetric,
            });
        }
    }
    commit(root, target).map(PinnedRevision::Commit)
}

pub(in super::super) fn resolve(
    root: &Path,
    target: &str,
    files: &[String],
) -> Result<Target, String> {
    if let Some(subject) = pending_changes(target) {
        return Ok(Target::Changes(subject));
    }
    inventory(root, pin_revision(root, target)?, files).map(Target::Commits)
}

/// A three-dot review is a symmetric set of commits, not Git diff's
/// merge-base-to-tip comparison.
pub(in super::super) fn inventory(
    root: &Path,
    revision: PinnedRevision,
    files: &[String],
) -> Result<RangeCommits, String> {
    let (from, to, separator) = match revision {
        PinnedRevision::Commit(revision) => {
            return Ok(RangeCommits {
                resolved_label: short_revision(&revision).to_owned(),
                commits: vec![revision],
                untouched: 0,
                merges: 0,
            });
        }
        PinnedRevision::Range {
            from,
            to,
            symmetric,
        } => (from, to, if symmetric { "..." } else { ".." }),
    };
    let range = format!("{from}{separator}{to}");
    // Only pinned object ids reach rev-list, so moving refs cannot change the
    // inventory between resolution and capture or add revision-list options.
    let all = rev_list(root, &["--reverse", "--topo-order", &range], &[])?;
    // Named files narrow the inventory to the commits that change them, so a
    // long range does not render one empty section per unrelated commit.
    let commits = if files.is_empty() {
        all.clone()
    } else {
        rev_list(root, &["--reverse", "--topo-order", &range], files)?
    };
    let merges = rev_list(root, &["--merges", &range], &[])?.len();
    Ok(RangeCommits {
        resolved_label: format!(
            "{}{separator}{}",
            short_revision(&from),
            short_revision(&to)
        ),
        untouched: all.len().saturating_sub(commits.len()),
        commits,
        merges,
    })
}

/// List commit ids. Paths are passed as literal pathspecs after `--`, so a
/// named file can never act as a revision, an option or pathspec magic.
fn rev_list(root: &Path, args: &[&str], paths: &[String]) -> Result<Vec<String>, String> {
    let output = crate::git_policy::operation_command(root, "git".as_ref(), "rev-list".as_ref())?
        .arg("rev-list")
        .args(args)
        .arg("--")
        .args(paths)
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
    }
    let commits = String::from_utf8(output.stdout).map_err(|error| error.to_string())?;
    Ok(commits.lines().map(str::to_owned).collect())
}
