//! Reading one commit range of a repository, file by file, for a review's
//! diff snapshot. The range is read once, when the round is created; the
//! apps can't run git, and worker branches and worktrees are reclaimed after
//! they settle, so the snapshot is what the apps page through later.

use std::path::Path;

use super::{diff_patch, git_bytes, git_text, resolve_review_commit};

/// One changed file of a commit range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeFile {
    pub path: String,
    /// The path before a rename or copy.
    pub old_path: Option<String>,
    /// `added`, `deleted`, `modified`, `renamed`, `copied` or `type_changed`.
    pub status: String,
    /// The file's hunks as unified diff text, from its first `@@` line; empty
    /// for a binary file or a change with no content lines.
    pub hunks: String,
}

/// A commit range with both ends resolved to commit ids.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitRange {
    pub base: String,
    pub head: String,
    pub files: Vec<RangeFile>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RangeError {
    /// One end does not resolve to a commit in the repository.
    UnknownRange,
    /// Git ran but failed to produce the diff.
    Git(String),
}

/// The repository's top-level directory, when `directory` is inside one.
pub fn repository_root(directory: &Path) -> Option<String> {
    let directory = directory.to_str()?;
    git_text(directory, &["rev-parse", "--show-toplevel"])
        .ok()
        .filter(|root| !root.is_empty())
}

/// Whether `revision` resolves to a commit in the repository at `repository`.
pub fn resolve_commit(repository: &Path, revision: &str) -> Option<String> {
    resolve_review_commit(repository.to_str()?, revision).ok()
}

fn status_word(code: &str) -> &'static str {
    match code.chars().next() {
        Some('A') => "added",
        Some('D') => "deleted",
        Some('R') => "renamed",
        Some('C') => "copied",
        Some('T') => "type_changed",
        _ => "modified",
    }
}

/// Parse `git diff --name-status -z` output: a status token, then one path,
/// or two (old, new) for a rename or copy.
fn parse_name_status(bytes: &[u8]) -> Vec<(String, Option<String>, String)> {
    let mut fields = bytes
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty())
        .map(|field| String::from_utf8_lossy(field).into_owned());
    let mut entries = Vec::new();
    while let Some(code) = fields.next() {
        let status = status_word(&code);
        if matches!(status, "renamed" | "copied") {
            let (Some(old), Some(new)) = (fields.next(), fields.next()) else {
                break;
            };
            entries.push((new, Some(old), status.to_string()));
        } else {
            let Some(path) = fields.next() else { break };
            entries.push((path, None, status.to_string()));
        }
    }
    entries
}

/// Read `base..head` in `repository` once: each changed file's path, old
/// path, status and hunks.
pub fn read_commit_range(
    repository: &Path,
    base: &str,
    head: &str,
) -> Result<CommitRange, RangeError> {
    let repo = repository.to_str().ok_or(RangeError::UnknownRange)?;
    let base = resolve_review_commit(repo, base).map_err(|_| RangeError::UnknownRange)?;
    let head = resolve_review_commit(repo, head).map_err(|_| RangeError::UnknownRange)?;
    // Both reads must agree on which paths Git considers renames.
    let names = git_bytes(
        repo,
        &[
            "-c",
            "core.quotepath=off",
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--find-renames",
            "--name-status",
            "-z",
            &base,
            &head,
        ],
    )
    .map_err(RangeError::Git)?;
    let diff = git_bytes(
        repo,
        &[
            "-c",
            "core.quotepath=off",
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--find-renames",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--unified=3",
            &base,
            &head,
        ],
    )
    .map_err(RangeError::Git)?;
    let diff = String::from_utf8_lossy(&diff);
    let mut hunks = diff_patch::hunks_by_path(&diff).map_err(RangeError::Git)?;
    let files = parse_name_status(&names)
        .into_iter()
        .map(|(path, old_path, status)| {
            let hunks = diff_patch::take_hunks(&mut hunks, &path, old_path.as_deref())?;
            Ok(RangeFile {
                path,
                old_path,
                status,
                hunks,
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(RangeError::Git)?;
    if !hunks.is_empty() {
        return Err(RangeError::Git("git diff contains unstatted paths".into()));
    }
    Ok(CommitRange { base, head, files })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn name_status_pairs_renames_with_their_old_path() {
        let parsed =
            parse_name_status(b"M\0src/a.rs\0R087\0old.rs\0new.rs\0A\0b.txt\0D\0gone.txt\0");
        assert_eq!(
            parsed,
            vec![
                ("src/a.rs".into(), None, "modified".into()),
                ("new.rs".into(), Some("old.rs".into()), "renamed".into()),
                ("b.txt".into(), None, "added".into()),
                ("gone.txt".into(), None, "deleted".into()),
            ]
        );
    }
}
