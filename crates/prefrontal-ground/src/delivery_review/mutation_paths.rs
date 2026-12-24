use super::{evidence_path, git_text};
use std::borrow::Cow;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

/// A render checks paths against one delivered commit, so the relative path
/// identifies the Git lookup. Working-tree lookups do not use the cache.
pub(super) struct MutationPaths<'a> {
    repo: Option<&'a str>,
    candidate: Option<&'a str>,
    commit_paths: HashMap<String, bool>,
}

impl<'a> MutationPaths<'a> {
    pub(super) fn new(repo: Option<&'a str>, candidate: Option<&'a str>) -> Self {
        Self {
            repo,
            candidate,
            commit_paths: HashMap::new(),
        }
    }

    /// Evidence must name the mutated path and line. Older reports instead
    /// showed the index diff during the mutation and after restoring the file.
    pub(super) fn recorded(&mut self, applied_evidence: &str) -> bool {
        let lower = applied_evidence.to_ascii_lowercase();
        let changed_against_index = lower.contains("git diff --stat")
            && lower.contains("non-empty")
            && lower.contains("index");
        let restored_against_index =
            lower.contains("after restore") && lower.contains("empty") && lower.contains("index");
        if changed_against_index && restored_against_index {
            return true;
        }
        let Some(path) = evidence_path(applied_evidence) else {
            return false;
        };
        let line_after_path = applied_evidence
            .split_once(path.as_str())
            .map(|(_, rest)| {
                rest.trim_matches(|character: char| {
                    character.is_whitespace()
                        || matches!(character, '`' | '"' | '\'' | ':' | ';' | ',')
                })
            })
            .is_some_and(|rest| !rest.is_empty());
        line_after_path && self.path_exists(&path)
    }

    fn path_exists(&mut self, path: &str) -> bool {
        let Some(repo) = self.repo else { return true };
        let named = Path::new(path);
        let relative = if named.is_absolute() {
            let Some(relative) = checkout_relative(Path::new(repo), named) else {
                return false;
            };
            let Ok(relative) = relative.into_os_string().into_string() else {
                return false;
            };
            Cow::Owned(relative)
        } else {
            if named.components().any(|part| {
                matches!(
                    part,
                    Component::Prefix(_) | Component::RootDir | Component::ParentDir
                )
            }) {
                return false;
            }
            Cow::Borrowed(path)
        };
        let relative = prefrontal_process::git_relative_key(&relative);
        match self.candidate {
            Some(commit) => *self
                .commit_paths
                .entry(relative.to_string())
                .or_insert_with(|| {
                    #[cfg(test)]
                    super::MUTATION_GIT_LOOKUPS.with(|count| count.set(count.get() + 1));
                    git_text(repo, &["cat-file", "-t", &format!("{commit}:{relative}")])
                        .is_ok_and(|kind| kind == "blob")
                }),
            None => Path::new(repo).join(relative.as_ref()).is_file(),
        }
    }
}

fn checkout_relative(repo: &Path, path: &Path) -> Option<PathBuf> {
    let repo = prefrontal_process::strip_windows_verbatim_prefix(repo);
    let path = prefrontal_process::strip_windows_verbatim_prefix(path);
    if path.components().any(|part| part == Component::ParentDir) {
        return None;
    }
    let physical_repo = repo.canonicalize().ok()?;
    let prefix = if prefrontal_process::path_starts_with(&path, &repo) {
        repo.as_ref()
    } else if prefrontal_process::path_starts_with(&path, &physical_repo) {
        &physical_repo
    } else {
        return None;
    };

    // A delivered file need not be present on disk. Check the nearest existing
    // entry for symlink escapes, then keep the lexical path for the Git lookup.
    let mut existing = path.as_ref();
    loop {
        match existing.symlink_metadata() {
            Ok(_) => break,
            Err(error)
                if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) =>
            {
                existing = existing.parent()?;
            }
            Err(_) => return None,
        }
    }
    if !prefrontal_process::path_starts_with(&existing.canonicalize().ok()?, &physical_repo) {
        return None;
    }
    Some(
        path.components()
            .skip(prefix.components().count())
            .collect(),
    )
}
